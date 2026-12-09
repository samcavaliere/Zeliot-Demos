// Condense custom transform: joins live NWS alerts, USGS earthquakes and NIFC wildfires to a
// sample insurance portfolio, scores every policy, and publishes exposure changes with the
// action each one routes to. Serves the Portfolio Risk Radar page at / and its data at /feed.
const http = require("http"), fs = require("fs");
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");
const PORT_BOOK = require("./portfolio.json");

const ALERT_TOPIC = env("ALERT_TOPIC", "wx.alerts.raw");
const QUAKE_TOPIC = env("QUAKE_TOPIC", "hz.quakes.raw");
const FIRE_TOPIC = env("FIRE_TOPIC", "hz.fires.raw");
const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC"], "risk.exposures");
const DLQ_TOPIC = env("DLQ_TOPIC", "risk.dlq");
const HTTP_PORT = +env("HTTP_PORT", "8080");

// Scoring model (same as the page): alert weight by type, polygon and flood-zone multipliers,
// wind penalty for wood frame and older buildings, fires within 25 km, M3.5+ quakes within 40 km.
const W = {"Flood Warning":40,"Flash Flood Warning":50,"Flood Watch":20,"Flash Flood Watch":22,"Flood Advisory":14,"Coastal Flood Warning":38,"Coastal Flood Advisory":18,"Storm Surge Warning":55,"Hurricane Warning":60,"Tropical Storm Warning":40,"Tornado Warning":60,"Tornado Watch":25,"Severe Thunderstorm Warning":38,"Severe Thunderstorm Watch":15,"High Wind Warning":30,"High Wind Watch":14,"Extreme Wind Warning":60,"Wind Advisory":12,"Lake Wind Advisory":6,"Red Flag Warning":35,"Fire Weather Watch":15,"Winter Storm Warning":28,"Ice Storm Warning":38,"Blizzard Warning":32,"Winter Weather Advisory":10,"Winter Storm Watch":12,"Hard Freeze Warning":18,"Freeze Warning":12,"Extreme Cold Warning":20};
const FLOODISH = /Flood|Surge|Hurricane|Tropical/;
const kind = e => /Fire|Red Flag/.test(e) ? "fire" : FLOODISH.test(e) ? "flood" : /Wind|Tornado|Thunder/.test(e) ? "wind" : /Winter|Ice|Blizzard|Freez|Cold|Snow/.test(e) ? "winter" : /Surf|Beach|Rip/.test(e) ? "coast" : "other";
const ROUTES = { claims: "Claims", notify: "Policyholder alerts", cat: "Cat desk", uw: "Underwriting" };

const alerts = new Map(), quakes = new Map(), fires = new Map();
const last = new Map(); // policy id -> last published score|route
const stats = { alerts_in: 0, hazards_in: 0, dlq: 0, exposures_out: 0, scored_runs: 0, started: new Date().toISOString(), last_scored: null };
let summary = { flagged: 0, tiv_musd: 0, top: [] };

const km = (a, b, c, d) => { const r = Math.PI / 180, x = (c - a) * r * Math.cos((b + d) / 2 * r), y = (d - b) * r; return Math.sqrt(x * x + y * y) * 6371; };
const inPoly = (pt, poly) => { let c = false; for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) { const [xi, yi] = poly[i], [xj, yj] = poly[j]; if ((yi > pt[1]) !== (yj > pt[1]) && pt[0] < (xj - xi) * (pt[1] - yi) / (yj - yi) + xi) c = !c; } return c; };
const activeFires = () => { const cut = Date.now() - 21 * 864e5; return [...fires.values()].filter(f => Date.parse(f.discovered || 0) >= cut || (f.contained_pct != null && f.contained_pct < 100 && f.acres > 500)); };
const activeQuakes = () => { const cut = Date.now() - 7 * 864e5; return [...quakes.values()].filter(q => Date.parse(q.time) >= cut); };
function prune() { const now = Date.now(); for (const [id, a] of alerts) if (Date.parse(a.ends) < now) alerts.delete(id); }

function scoreAll() {
  prune();
  const byFips = new Map();
  for (const a of alerts.values()) for (const f of a.county_fips) { if (!byFips.has(f)) byFips.set(f, []); byFips.get(f).push(a); }
  const F = activeFires(), Q = activeQuakes().filter(q => q.mag >= 3.5);
  const res = [];
  for (const p of PORT_BOOK) {
    let s = 0; const h = [];
    for (const a of byFips.get(p.fips) || []) {
      let w = W[a.event] ?? 5; const ip = a.polygon ? inPoly([p.lon, p.lat], a.polygon) : false;
      if (a.polygon && !ip) w *= .5; if (ip) w *= 1.5;
      if (FLOODISH.test(a.event)) w *= /^V/.test(p.zone) ? 1.6 : /^A/.test(p.zone) ? 1.4 : p.zone === "X5" ? 1.15 : .8;
      if (kind(a.event) === "wind") w *= (p.k === "Wood frame" ? 1.25 : 1) * (p.y < 1980 ? 1.1 : 1);
      s += w; h.push({ type: "nws", label: a.event, office: a.office, id: a.id });
    }
    for (const f of F) { const d = km(p.lon, p.lat, f.lon, f.lat); if (d < 25) { const rx = /\bRX\b|Rx|Pile/i.test(f.name); s += (rx ? 12 : 30) * (1 - d / 25) * (f.contained_pct == null || f.contained_pct < 100 ? 1 : .4); h.push({ type: "fire", label: `${rx ? "Prescribed burn" : "Wildfire"} ${f.name}, ${Math.round(d)} km`, id: f.id }); } }
    for (const q of Q) { const d = km(p.lon, p.lat, q.lon, q.lat); if (d < 40) { s += 10 + (q.mag - 3.5) * 15; h.push({ type: "quake", label: `M${q.mag.toFixed(1)} quake ${Math.round(d)} km`, id: q.id }); } }
    if (/^V|^A/.test(p.zone)) { s += 8; h.push({ type: "flood_zone", label: "FEMA zone " + p.zone }); }
    const score = Math.min(100, Math.round(s));
    const route = score >= 60 ? ["claims", "notify", "cat"] : score >= 40 ? ["notify", "uw"] : score >= 25 ? ["uw"] : [];
    res.push({ p, score, route, h });
  }
  return res;
}

const kafka = new Kafka({ ...kafkaConfig("risk-radar"), logLevel: logLevel.WARN });
const producer = kafka.producer();
// Fresh group per start: state is rebuilt from the topics' retained history after a restart.
const consumer = kafka.consumer({ groupId: env("GROUP_ID", "") || `risk-radar-${Date.now()}` });

let timer = null;
const schedule = () => { if (!timer) timer = setTimeout(run, 3000); };
async function run() {
  timer = null;
  const res = scoreAll(), out = [];
  for (const r of res) {
    const fp = `${r.score}|${r.route.join(",")}`, prev = last.get(r.p.id);
    if (fp === (prev || "0|")) continue;
    last.set(r.p.id, fp);
    out.push({ key: r.p.id, value: JSON.stringify({ type: "risk.exposure", policy: r.p.id, name: r.p.n, occupancy: r.p.t, city: r.p.c, county_fips: r.p.fips,
      point: [r.p.lon, r.p.lat], tiv_musd: r.p.tiv, flood_zone: r.p.zone, score: r.score, previous_score: prev ? +prev.split("|")[0] : 0,
      hazards: r.h, routed_to: r.route.map(k => ROUTES[k]), decided_at: new Date().toISOString() }) });
  }
  if (out.length) { await producer.send({ topic: OUTPUT_TOPIC, messages: out }); stats.exposures_out += out.length; }
  const hot = res.filter(r => r.h.some(h => h.type !== "flood_zone"));
  summary = { flagged: hot.length, tiv_musd: Math.round(hot.reduce((s, r) => s + r.p.tiv, 0) * 100) / 100,
    top: res.filter(r => r.score > 0).sort((a, b) => b.score - a.score || b.p.tiv - a.p.tiv).slice(0, 15).map(r => ({ id: r.p.id, score: r.score, routed_to: r.route.map(k => ROUTES[k]) })) };
  stats.scored_runs++; stats.last_scored = new Date().toISOString();
  console.log(`${stats.last_scored} scored ${res.length} policies: ${alerts.size} alerts, ${fires.size} fires, ${quakes.size} quakes, ${hot.length} flagged, ${out.length} exposure changes -> ${OUTPUT_TOPIC}`);
}

function onAlert(a) {
  if (!a.id || !a.event || !a.ends || !Array.isArray(a.county_fips)) { stats.dlq++; return { dlq: "alert missing id, event, end time or counties" }; }
  if (a.message_type === "Cancel") alerts.delete(a.id); else alerts.set(a.id, a);
}
function onHazard(h) {
  if (h.source === "usgs" && h.mag != null && h.lon != null) quakes.set(h.id, h);
  else if (h.source === "nifc" && h.lon != null) fires.set(h.id, h);
  else { stats.dlq++; return { dlq: "unknown hazard record" }; }
}

// Page + feed. The page reads /feed every minute when it is served from Condense.
let page = null; try { page = fs.readFileSync(__dirname + "/radar.html.gz"); } catch { console.log("no radar.html.gz, feed only"); }
http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  const path = req.url.split("?")[0];
  if (page && !path.includes("/feed") && !path.includes("/health")) {
    res.setHeader("Content-Type", "text/html; charset=utf-8"); res.setHeader("Content-Encoding", "gzip"); res.setHeader("Cache-Control", "no-cache");
    return res.end(page);
  }
  res.setHeader("Content-Type", "application/json");
  if (path.includes("/health")) return res.end('{"ok":true}');
  prune();
  res.end(JSON.stringify({ taken: stats.last_scored || new Date().toISOString(), stats, summary,
    alerts: [...alerts.values()].map(a => ({ e: a.event, fips: a.county_fips, ends: (a.ends || "").slice(0, 16), o: (a.office || "").replace("NWS ", ""), poly: a.polygon })),
    fires: activeFires().map(f => ({ lon: f.lon, lat: f.lat, name: f.name, acres: f.acres, pc: f.contained_pct, st: f.state, d: (f.discovered || "").slice(0, 10) })),
    quakes: activeQuakes().map(q => ({ lon: q.lon, lat: q.lat, mag: q.mag, place: q.place, t: q.time.slice(0, 16) })) }));
}).listen(HTTP_PORT, () => console.log(`radar on :${HTTP_PORT}`));

(async () => {
  await producer.connect(); await consumer.connect();
  const inTopics = first(["INPUT_TOPICS", "SUBSCRIBE_TOPIC", "INPUT_TOPIC"], `${ALERT_TOPIC},${QUAKE_TOPIC},${FIRE_TOPIC}`).split(",").map(s => s.trim()).filter(Boolean);
  console.log("subscribing to", inTopics.join(","), "publishing to", OUTPUT_TOPIC);
  await consumer.subscribe({ topics: inTopics, fromBeginning: env("FROM_BEGINNING", "true") === "true" });
  await consumer.run({ eachBatch: async ({ batch }) => {
    const dlq = [];
    for (const m of batch.messages) {
      let v, r; try { v = JSON.parse(m.value.toString()); } catch { stats.dlq++; dlq.push({ value: JSON.stringify({ reason: "unparseable", topic: batch.topic }) }); continue; }
      if (v.source === "nws") { stats.alerts_in++; r = onAlert(v); }
      else if (v.source === "usgs" || v.source === "nifc") { stats.hazards_in++; r = onHazard(v); }
      else { stats.dlq++; r = { dlq: "unknown source" }; }
      if (r && r.dlq) dlq.push({ value: JSON.stringify({ reason: r.dlq, topic: batch.topic, record: v }) });
    }
    if (dlq.length) await producer.send({ topic: DLQ_TOPIC, messages: dlq });
    schedule();
  } });
  setInterval(schedule, 60e3); // re-score every minute so expired alerts drop off
})().catch(e => { console.error(e); process.exit(1); });
process.on("SIGTERM", async () => { await consumer.disconnect(); await producer.disconnect(); process.exit(0); });
