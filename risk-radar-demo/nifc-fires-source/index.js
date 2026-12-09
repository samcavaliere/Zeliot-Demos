// Condense custom input connector: polls NIFC WFIGS current wildland fire incidents (50+ acres)
// and publishes new fires, and changes in size or containment, to Kafka.
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");

const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC", "KAFKA_TOPIC"], "hz.fires.raw");
const POLL_SECONDS = +env("POLL_SECONDS", "300");
const URL = env("FIRE_URL", "https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services/WFIGS_Incident_Locations_Current/FeatureServer/0/query?where=IncidentSize%3E%3D50&outFields=IrwinID,IncidentName,IncidentSize,PercentContained,FireDiscoveryDateTime,POOState&returnGeometry=true&outSR=4326&f=json");

const seen = new Map();
const kafka = new Kafka({ ...kafkaConfig("nifc-fires-source"), logLevel: logLevel.WARN });
const producer = kafka.producer();

async function poll() {
  const r = await fetch(URL, { headers: { "User-Agent": "condense-risk-radar-demo" } });
  if (!r.ok) throw new Error(`NIFC ${r.status}`);
  const j = await r.json(), feats = j.features || [], msgs = [];
  for (const f of feats) {
    const a = f.attributes, id = a.IrwinID || a.IncidentName, fp = `${a.IncidentSize}|${a.PercentContained}`;
    if (!f.geometry || seen.get(id) === fp) continue;
    seen.set(id, fp);
    msgs.push({ key: id, value: JSON.stringify({ source: "nifc", type: "wildfire", id, name: a.IncidentName,
      acres: Math.round(a.IncidentSize || 0), contained_pct: a.PercentContained, state: (a.POOState || "").replace("US-", ""),
      discovered: a.FireDiscoveryDateTime ? new Date(a.FireDiscoveryDateTime).toISOString() : null,
      lon: f.geometry.x, lat: f.geometry.y, ingested_at: new Date().toISOString() }) });
  }
  if (msgs.length) await producer.send({ topic: OUTPUT_TOPIC, messages: msgs });
  console.log(`${new Date().toISOString()} nifc: ${feats.length} fires in feed, ${msgs.length} new or changed -> ${OUTPUT_TOPIC}`);
}

(async () => {
  await producer.connect();
  const loop = async () => { try { await poll(); } catch (e) { console.error("poll failed:", e.message); } setTimeout(loop, POLL_SECONDS * 1000); };
  loop();
})();
process.on("SIGTERM", async () => { await producer.disconnect(); process.exit(0); });
