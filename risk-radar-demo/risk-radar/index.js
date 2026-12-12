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
// Component health for the status panel: last event seen from each source connector, and the Kafka link.
const health = { sources: { nws: { n: 0, last: null }, usgs: { n: 0, last: null }, nifc: { n: 0, last: null } },
  kafka: { state: "connecting", since: new Date().toISOString(), error: null }, replay_done: false, errors: 0, last_error: null };
const setKafka = (state, error) => { if (health.kafka.state !== state) health.kafka.since = new Date().toISOString(); health.kafka.state = state; if (error) health.kafka.error = String(error).slice(0, 200); };
const noteError = (where, e) => { health.errors++; health.last_error = `${new Date().toISOString()} ${where}: ${(e && e.message) || e}`.slice(0, 300); console.error(where, e); };
// Replay window per topic on start. Older history can't change the current picture, and replaying all of it
// on every restart is slow and memory hungry.
const REPLAY_DAYS = { alerts: +env("ALERT_REPLAY_DAYS", "4"), quakes: +env("QUAKE_REPLAY_DAYS", "8"), fires: +env("FIRE_REPLAY_DAYS", "30") };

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
  try { await scoreAndPublish(); } catch (e) { noteError("scoring", e); }
}
async function scoreAndPublish() {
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
  if (a.message_type === "Cancel") alerts.delete(a.id);
  else if (Date.parse(a.ends) >= Date.now()) alerts.set(a.id, { id: a.id, event: a.event, office: a.office, ends: a.ends, county_fips: a.county_fips, polygon: a.polygon || null });
}
function onHazard(h) {
  if (h.source === "usgs" && h.mag != null && h.lon != null) quakes.set(h.id, { id: h.id, mag: h.mag, place: h.place, time: h.time, lon: h.lon, lat: h.lat });
  else if (h.source === "nifc" && h.lon != null) fires.set(h.id, { id: h.id, name: h.name, acres: h.acres, contained_pct: h.contained_pct, state: h.state, discovered: h.discovered, lon: h.lon, lat: h.lat });
  else { stats.dlq++; return { dlq: "unknown hazard record" }; }
}

function statusNow() {
  const m = process.memoryUsage();
  return { ok: health.kafka.state === "running", now: new Date().toISOString(), started: stats.started, uptime_s: Math.round(process.uptime()),
    kafka: health.kafka, replay_done: health.replay_done, sources: health.sources, last_scored: stats.last_scored,
    memory_mb: Math.round(m.rss / 1048576), heap_mb: Math.round(m.heapUsed / 1048576), errors: health.errors, last_error: health.last_error,
    counts: { alerts: alerts.size, quakes: quakes.size, fires: fires.size } };
}

// Page + feed. The page reads /feed every minute when it is served from Condense.
let page = null; try { page = fs.readFileSync(__dirname + "/radar.html.gz"); } catch { console.log("no radar.html.gz, feed only"); }
let statusPage = null; try { statusPage = fs.readFileSync(__dirname + "/status.html.gz"); } catch {}
http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  const path = req.url.split("?")[0];
  if (statusPage && path.includes("/status")) { res.setHeader("Content-Type", "text/html; charset=utf-8"); res.setHeader("Content-Encoding", "gzip"); res.setHeader("Cache-Control", "no-cache"); return res.end(statusPage); }
  if (page && !path.includes("/feed") && !path.includes("/health")) {
    res.setHeader("Content-Type", "text/html; charset=utf-8"); res.setHeader("Content-Encoding", "gzip"); res.setHeader("Cache-Control", "no-cache");
    return res.end(page);
  }
  res.setHeader("Content-Type", "application/json");
  if (path.includes("/health")) return res.end(JSON.stringify(statusNow()));
  prune();
  res.end(JSON.stringify({ taken: stats.last_scored || new Date().toISOString(), stats, summary, health: statusNow(),
    alerts: [...alerts.values()].map(a => ({ e: a.event, fips: a.county_fips, ends: (a.ends || "").slice(0, 16), o: (a.office || "").replace("NWS ", ""), poly: a.polygon })),
    fires: activeFires().map(f => ({ lon: f.lon, lat: f.lat, name: f.name, acres: f.acres, pc: f.contained_pct, st: f.state, d: (f.discovered || "").slice(0, 10) })),
    quakes: activeQuakes().map(q => ({ lon: q.lon, lat: q.lat, mag: q.mag, place: q.place, t: q.time.slice(0, 16) })) }));
}).listen(HTTP_PORT, () => console.log(`radar on :${HTTP_PORT}`));

consumer.on(consumer.events.CRASH, e => { setKafka("error", e.payload && e.payload.error); noteError("kafka consumer crash", e.payload && e.payload.error); });
consumer.on(consumer.events.DISCONNECT, () => setKafka("disconnected"));
consumer.on(consumer.events.GROUP_JOIN, () => setKafka("running"));
process.on("unhandledRejection", e => noteError("unhandled", e));

(async () => {
  await producer.connect(); await consumer.connect(); setKafka("joining");
  const inTopics = first(["INPUT_TOPICS", "SUBSCRIBE_TOPIC", "INPUT_TOPIC"], `${ALERT_TOPIC},${QUAKE_TOPIC},${FIRE_TOPIC}`).split(",").map(s => s.trim()).filter(Boolean);
  console.log("subscribing to", inTopics.join(","), "publishing to", OUTPUT_TOPIC);
  // Start each topic at the beginning of its replay window instead of the start of retention.
  const admin = kafka.admin(); const seeks = [];
  try {
    await admin.connect();
    const days = t => t === ALERT_TOPIC ? REPLAY_DAYS.alerts : t === QUAKE_TOPIC ? REPLAY_DAYS.quakes : t === FIRE_TOPIC ? REPLAY_DAYS.fires : 7;
    for (const t of inTopics) for (const o of await admin.fetchTopicOffsetsByTimestamp(t, Date.now() - days(t) * 864e5)) if (+o.offset >= 0) seeks.push({ topic: t, partition: o.partition, offset: o.offset });
    console.log("replay start offsets", JSON.stringify(seeks));
  } catch (e) { noteError("offset lookup, replaying from the beginning", e); }
  finally { await admin.disconnect().catch(() => {}); }
  await consumer.subscribe({ topics: inTopics, fromBeginning: true });
  await consumer.run({ eachBatch: async ({ batch }) => {
    const dlq = [];
    for (const m of batch.messages) {
      let v, r; try { v = JSON.parse(m.value.toString()); } catch { stats.dlq++; dlq.push({ value: JSON.stringify({ reason: "unparseable", topic: batch.topic }) }); continue; }
      const src = health.sources[v.source]; if (src) { src.n++; const ts = new Date(+m.timestamp || Date.now()).toISOString(); if (!src.last || ts > src.last) src.last = ts; }
      if (v.source === "nws") { stats.alerts_in++; r = onAlert(v); }
      else if (v.source === "usgs" || v.source === "nifc") { stats.hazards_in++; r = onHazard(v); }
      else { stats.dlq++; r = { dlq: "unknown source" }; }
      if (r && r.dlq) dlq.push({ value: JSON.stringify({ reason: r.dlq, topic: batch.topic, record: v }) });
    }
    if (dlq.length) await producer.send({ topic: DLQ_TOPIC, messages: dlq });
    if (!health.replay_done && batch.highWatermark && +batch.lastOffset() >= +batch.highWatermark - 1) health.replay_done = true;
    schedule();
  } });
  for (const s of seeks) consumer.seek(s);
  setInterval(schedule, 60e3); // re-score every minute so expired alerts drop off
})().catch(e => { console.error(e); process.exit(1); });
process.on("SIGTERM", async () => { await consumer.disconnect(); await producer.disconnect(); process.exit(0); });
