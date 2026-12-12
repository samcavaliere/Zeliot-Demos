// Condense custom transform: joins METAR observations and NWS alerts on location and time,
// evaluates parametric policy triggers, and publishes trigger events with full evidence.
// Also serves GET /feed (CORS) so a demo page can watch triggers live.
const http = require("http");
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");
const { stations, policies } = require("./policies.json");

const METAR_TOPIC = env("METAR_TOPIC", "wx.metar.raw");
const ALERT_TOPIC = env("ALERT_TOPIC", "wx.alerts.raw");
const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC"], "parametric.triggers");
const DLQ_TOPIC = env("DLQ_TOPIC", "wx.dlq");
const JOIN_WINDOW_MIN = +env("JOIN_WINDOW_MIN", "60");
const MAX_STATION_KM = +env("MAX_STATION_KM", "50");
const PORT = +env("HTTP_PORT", "8080");

const PROD = {
  wind: { alert: e => /High Wind|Wind Advisory|Extreme Wind|Tornado|Severe Thunderstorm|Hurricane|Tropical Storm/.test(e),
          metric: (o) => Math.max(o.gust_kt || 0, o.peak_wind_kt || 0, o.wind_kt || 0), unit: "kt",
          tier: v => v >= 50 ? 1 : v >= 45 ? .75 : v >= 40 ? .5 : 0 },
  flood: { alert: e => /Flood Warning|Flash Flood/.test(e), metric: (o, s) => s.rain6, unit: "in",
           tier: v => v >= .75 ? 1 : v >= .25 ? .5 : 0 },
  freeze: { alert: e => /Winter|Freeze|Cold|Ice Storm|Blizzard|Wind Chill/.test(e), metric: (o, s) => s.cold2, unit: "C",
            tier: v => v != null && v <= -15 ? 1 : 0 },
};

// state
const st = {}; for (const id of Object.keys(stations)) st[id] = { rain: [], rain6: 0, coldRun: 0, cold2: null, last: null };
const alerts = new Map();
const pol = policies.filter(p => p.station_km <= MAX_STATION_KM).map(p => ({ ...p, state: "clear", tier: 0 }));
const byStation = {}; for (const p of pol) (byStation[p.station] = byStation[p.station] || []).push(p);
const feed = []; const stats = { metar: 0, alerts: 0, dlq: 0, joined: 0, triggers: 0, armed: 0, started: new Date().toISOString(), last_metar: null, last_alert: null };
const stamp = m => new Date(+m.timestamp || Date.now()).toISOString();
let statusPage = null; try { statusPage = require("fs").readFileSync(__dirname + "/status.html.gz"); } catch {}

const inPoly = (pt, poly) => { let c = false; for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) { const [xi, yi] = poly[i], [xj, yj] = poly[j]; if ((yi > pt[1]) !== (yj > pt[1]) && pt[0] < (xj - xi) * (pt[1] - yi) / (yj - yi) + xi) c = !c; } return c; };
function coveringAlert(p, t) {
  const w = JOIN_WINDOW_MIN * 60e3;
  for (const a of alerts.values()) {
    if (!PROD[p.prod].alert(a.event)) continue;
    const from = Date.parse(a.effective || a.onset) - w, to = Date.parse(a.ends) + w;
    if (!(t >= from && t <= to)) continue;
    if (a.polygon && inPoly([p.lon, p.lat], a.polygon)) return { a, match: "inside warning polygon" };
    if (!a.polygon && p.county_fips && a.county_fips.includes(p.county_fips)) return { a, match: `county ${p.county_fips}` };
  }
  return null;
}

const kafka = new Kafka({ ...kafkaConfig("parametric-trigger"), logLevel: logLevel.WARN });
const producer = kafka.producer();
// A fresh group on every start re-reads both topics from the start of retention, so the
// in-memory alert and station state is rebuilt after a restart or a version change.
const consumer = kafka.consumer({ groupId: env("GROUP_ID", "") || `parametric-trigger-${Date.now()}` });
const out = [];
const emit = (topic, key, obj) => out.push({ topic, messages: [{ key, value: JSON.stringify(obj) }] });
const push = ev => { feed.unshift(ev); if (feed.length > 300) feed.pop(); };

function onObs(o) {
  const s = st[o.station]; if (!s) return;
  if (o.wind_kt == null && o.temp_c == null) { stats.dlq++; emit(DLQ_TOPIC, o.station, { reason: "no wind or temp", record: o }); return; }
  const t = Date.parse(o.obs_time);
  s.last = o; s.rain.push([t, o.precip_in || 0]); s.rain = s.rain.filter(r => r[0] > t - 6 * 3600e3); s.rain6 = s.rain.reduce((a, r) => a + r[1], 0);
  if (o.temp_c != null) { s.coldRun = o.temp_c <= -15 ? s.coldRun + 1 : 0; s.cold2 = s.coldRun >= 2 ? o.temp_c : null; }
  for (const p of byStation[o.station] || []) evaluate(p, o, s, t);
}
function evaluate(p, o, s, t) {
  const pr = PROD[p.prod], v = pr.metric(o, s), tier = pr.tier(v), cov = coveringAlert(p, t);
  if (!tier && !cov) return;
  stats.joined++;
  if (tier && cov) {
    if (p.state === "triggered" && tier <= p.tier) return;
    const first = p.state !== "triggered"; p.state = "triggered"; p.tier = tier; if (first) stats.triggers++;
    const ev = { type: "parametric.trigger", policy: p.id, insured: p.ins, product: p.prod, point: [p.lon, p.lat], county_fips: p.county_fips,
      station: { id: o.station, name: o.name, distance_km: p.station_km, obs_time: o.obs_time, metric: v, unit: pr.unit, raw: o.raw },
      nws_alert: { id: cov.a.id, event: cov.a.event, office: cov.a.office, match: cov.match, ends: cov.a.ends },
      tier_pct: tier * 100, limit_usd: p.limit, payout_usd: p.limit * tier, upgraded: !first, decided_at: new Date().toISOString() };
    emit(OUTPUT_TOPIC, p.id, ev); push(ev);
    console.log(`TRIGGER ${p.id} ${p.prod} ${v}${pr.unit} @${o.station} + ${cov.a.event} -> $${p.limit * tier}`);
  } else if (p.state === "clear") {
    p.state = "armed"; stats.armed++;
    const ev = { type: "parametric.armed", policy: p.id, insured: p.ins, product: p.prod, point: [p.lon, p.lat], waiting_on: tier ? "nws_alert" : "station",
      station: { id: o.station, obs_time: o.obs_time, metric: v, unit: pr.unit }, nws_alert: cov ? { event: cov.a.event, office: cov.a.office, match: cov.match } : null, decided_at: new Date().toISOString() };
    emit(OUTPUT_TOPIC, p.id, ev); push(ev);
  }
}
function onAlert(a) {
  if (!a.ends || !a.event) { stats.dlq++; emit(DLQ_TOPIC, a.id || "alert", { reason: "alert missing event or end time", record: a }); return; }
  alerts.set(a.id, a);
  const now = Date.now(); for (const [id, x] of alerts) if (Date.parse(x.ends) + JOIN_WINDOW_MIN * 60e3 < now) alerts.delete(id);
  // re-check stations whose latest reading may now satisfy the join
  for (const [id, s] of Object.entries(st)) if (s.last) for (const p of byStation[id] || []) evaluate(p, s.last, s, Date.parse(s.last.obs_time));
}

// The Trigger Monitor page (gzipped) is served at / so one Condense URL shows the live demo.
let page = null; try { page = require("fs").readFileSync(__dirname + "/monitor.html.gz"); } catch { console.log("no monitor.html.gz, feed only"); }
http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  const path = req.url.split("?")[0];
  if (statusPage && path.includes("/status")) { res.setHeader("Content-Type", "text/html; charset=utf-8"); res.setHeader("Content-Encoding", "gzip"); res.setHeader("Cache-Control", "no-cache"); return res.end(statusPage); }
  if (page && !path.includes("/feed") && !path.includes("/health")) {
    res.setHeader("Content-Type", "text/html; charset=utf-8"); res.setHeader("Content-Encoding", "gzip"); res.setHeader("Cache-Control", "no-cache");
    return res.end(page);
  }
  res.setHeader("Content-Type", "application/json");
  if (path.includes("/health")) return res.end('{"ok":true}');
  res.end(JSON.stringify({ stats, active_alerts: alerts.size, policies: pol.map(p => ({ id: p.id, state: p.state, tier: p.tier })), events: feed }));
}).listen(PORT, () => console.log(`feed on :${PORT}`));

(async () => {
  await producer.connect(); await consumer.connect();
  // Input topics: INPUT_TOPICS / SUBSCRIBE_TOPIC / INPUT_TOPIC (comma list) override the two defaults.
  const inTopics = first(["INPUT_TOPICS", "SUBSCRIBE_TOPIC", "INPUT_TOPIC"], `${METAR_TOPIC},${ALERT_TOPIC}`).split(",").map(s => s.trim()).filter(Boolean);
  console.log("subscribing to", inTopics.join(","), "publishing to", OUTPUT_TOPIC);
  await consumer.subscribe({ topics: inTopics, fromBeginning: env("FROM_BEGINNING", "true") === "true" });
  await consumer.run({ eachBatch: async ({ batch }) => {
    for (const m of batch.messages) {
      let v; try { v = JSON.parse(m.value.toString()); } catch { stats.dlq++; emit(DLQ_TOPIC, "bad-json", { reason: "unparseable", topic: batch.topic }); continue; }
      // Route by record shape, so one merged topic works as well as two separate ones.
      if (v.source === "nws" || (v.source !== "metar" && batch.topic === ALERT_TOPIC)) { stats.alerts++; const t = stamp(m); if (!stats.last_alert || t > stats.last_alert) stats.last_alert = t; onAlert(v); }
      else if (v.source === "metar" || batch.topic === METAR_TOPIC) { stats.metar++; const t = stamp(m); if (!stats.last_metar || t > stats.last_metar) stats.last_metar = t; onObs(v); }
      else { stats.dlq++; emit(DLQ_TOPIC, "unknown", { reason: "unknown source", topic: batch.topic }); }
    }
    if (out.length) { await producer.sendBatch({ topicMessages: out.splice(0) }); }
  } });
})().catch(e => { console.error(e); process.exit(1); });
process.on("SIGTERM", async () => { await consumer.disconnect(); await producer.disconnect(); process.exit(0); });
