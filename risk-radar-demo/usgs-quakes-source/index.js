// Condense custom input connector: polls the USGS real-time earthquake feed (M2.5+, past 7 days)
// and publishes new or updated quakes to Kafka.
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");

const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC", "KAFKA_TOPIC"], "hz.quakes.raw");
const POLL_SECONDS = +env("POLL_SECONDS", "300");
const URL = env("USGS_URL", "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_week.geojson");

const seen = new Map();
const kafka = new Kafka({ ...kafkaConfig("usgs-quakes-source"), logLevel: logLevel.WARN });
const producer = kafka.producer();

async function poll() {
  const r = await fetch(URL, { headers: { "User-Agent": "condense-risk-radar-demo" } });
  if (!r.ok) throw new Error(`USGS ${r.status}`);
  const j = await r.json(), msgs = [];
  for (const f of j.features) {
    const p = f.properties, [lon, lat, depth] = f.geometry.coordinates, fp = `${p.mag}|${p.updated}`;
    if (seen.get(f.id) === fp) continue;
    seen.set(f.id, fp);
    msgs.push({ key: f.id, value: JSON.stringify({ source: "usgs", type: "earthquake", id: f.id, mag: p.mag, place: p.place,
      time: new Date(p.time).toISOString(), lon, lat, depth_km: depth, url: p.url, ingested_at: new Date().toISOString() }) });
  }
  if (msgs.length) await producer.send({ topic: OUTPUT_TOPIC, messages: msgs });
  console.log(`${new Date().toISOString()} usgs: ${j.features.length} quakes in feed, ${msgs.length} new or updated -> ${OUTPUT_TOPIC}`);
}

(async () => {
  await producer.connect();
  const loop = async () => { try { await poll(); } catch (e) { console.error("poll failed:", e.message); } setTimeout(loop, POLL_SECONDS * 1000); };
  loop();
})();
process.on("SIGTERM", async () => { await producer.disconnect(); process.exit(0); });
