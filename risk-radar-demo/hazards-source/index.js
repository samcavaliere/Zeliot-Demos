// Condense custom input connector: polls the USGS earthquake feed and NIFC WFIGS wildfire
// incidents, and publishes new or changed hazards to one Kafka topic.
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");

const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC", "KAFKA_TOPIC"], "hz.events.raw");
const POLL_SECONDS = +env("POLL_SECONDS", "300");
const USGS_URL = env("USGS_URL", "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_week.geojson");
const FIRE_URL = env("FIRE_URL", "https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services/WFIGS_Incident_Locations_Current/FeatureServer/0/query?where=IncidentSize%3E%3D50&outFields=IrwinID,IncidentName,IncidentSize,PercentContained,FireDiscoveryDateTime,POOState&returnGeometry=true&outSR=4326&f=json");

const seen = new Map(); // id -> fingerprint of the last version sent
const kafka = new Kafka({ ...kafkaConfig("hazards-source"), logLevel: logLevel.WARN });
const producer = kafka.producer();
const getJSON = async u => { const r = await fetch(u, { headers: { "User-Agent": "condense-risk-radar-demo" } }); if (!r.ok) throw new Error(`${r.status} ${u.slice(0, 40)}`); return r.json(); };

function changed(id, fp, msgs, rec) {
  if (seen.get(id) === fp) return;
  seen.set(id, fp);
  msgs.push({ key: id, value: JSON.stringify({ ...rec, ingested_at: new Date().toISOString() }) });
}

async function poll() {
  const msgs = []; let nq = 0, nf = 0;
  try {
    const q = await getJSON(USGS_URL);
    for (const f of q.features) {
      const p = f.properties, [lon, lat, depth] = f.geometry.coordinates; nq++;
      changed("usgs:" + f.id, `${p.mag}|${p.updated}`, msgs, { source: "usgs", type: "earthquake", id: f.id, mag: p.mag, place: p.place,
        time: new Date(p.time).toISOString(), lon, lat, depth_km: depth, url: p.url });
    }
  } catch (e) { console.error("usgs poll failed:", e.message); }
  try {
    const j = await getJSON(FIRE_URL);
    for (const f of j.features || []) {
      const a = f.attributes, id = a.IrwinID || a.IncidentName; nf++;
      if (!f.geometry) continue;
      changed("nifc:" + id, `${a.IncidentSize}|${a.PercentContained}`, msgs, { source: "nifc", type: "wildfire", id, name: a.IncidentName,
        acres: Math.round(a.IncidentSize || 0), contained_pct: a.PercentContained, state: (a.POOState || "").replace("US-", ""),
        discovered: a.FireDiscoveryDateTime ? new Date(a.FireDiscoveryDateTime).toISOString() : null, lon: f.geometry.x, lat: f.geometry.y });
    }
  } catch (e) { console.error("nifc poll failed:", e.message); }
  if (msgs.length) await producer.send({ topic: OUTPUT_TOPIC, messages: msgs });
  console.log(`${new Date().toISOString()} hazards: ${nq} quakes, ${nf} fires, ${msgs.length} new or changed -> ${OUTPUT_TOPIC}`);
}

(async () => {
  await producer.connect();
  const loop = async () => { try { await poll(); } catch (e) { console.error("poll failed:", e.message); } setTimeout(loop, POLL_SECONDS * 1000); };
  loop();
})();
process.on("SIGTERM", async () => { await producer.disconnect(); process.exit(0); });
