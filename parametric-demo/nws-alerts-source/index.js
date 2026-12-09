// Condense custom input connector: polls NWS active alerts (CAP) and publishes new or updated alerts with their geography.
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");

const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC", "KAFKA_TOPIC"], "wx.alerts.raw");
const POLL_SECONDS = +env("POLL_SECONDS", "60");
const UA = env("USER_AGENT", "(condense-parametric-demo, demo@example.com)");
const EVENTS = env("EVENT_FILTER", ""); // optional comma list, empty = all

const seen = new Map(); // id|sent
const kafka = new Kafka({ ...kafkaConfig("nws-alerts-source"), logLevel: logLevel.WARN });
const producer = kafka.producer();

async function poll() {
  const res = await fetch("https://api.weather.gov/alerts/active?status=actual", { headers: { "User-Agent": UA, Accept: "application/geo+json" } });
  if (!res.ok) throw new Error(`NWS ${res.status}`);
  const j = await res.json();
  const msgs = [];
  for (const f of j.features) {
    const p = f.properties;
    if (EVENTS && !EVENTS.split(",").includes(p.event)) continue;
    const key = `${p.id}|${p.sent}`;
    if (seen.has(key)) continue;
    seen.set(key, Date.now());
    const fips = (p.geocode?.SAME || []).filter(s => /^0\d{5}$/.test(s)).map(s => s.slice(1));
    msgs.push({ key: p.id, value: JSON.stringify({
      source: "nws", id: p.id, event: p.event, severity: p.severity, urgency: p.urgency, certainty: p.certainty,
      office: p.senderName, headline: p.headline, area: p.areaDesc,
      effective: p.effective, onset: p.onset, ends: p.ends || p.expires, message_type: p.messageType,
      county_fips: fips, polygon: f.geometry && f.geometry.type === "Polygon" ? f.geometry.coordinates[0] : null,
      ingested_at: new Date().toISOString() }) });
  }
  const cut = Date.now() - 48 * 3600e3; for (const [k, t] of seen) if (t < cut) seen.delete(k);
  if (msgs.length) await producer.send({ topic: OUTPUT_TOPIC, messages: msgs });
  console.log(`${new Date().toISOString()} nws: ${j.features.length} active, ${msgs.length} new -> ${OUTPUT_TOPIC}`);
}

(async () => {
  await producer.connect();
  const loop = async () => { try { await poll(); } catch (e) { console.error("poll failed:", e.message); } setTimeout(loop, POLL_SECONDS * 1000); };
  loop();
})();
process.on("SIGTERM", async () => { await producer.disconnect(); process.exit(0); });
