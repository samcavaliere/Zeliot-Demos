// Condense custom input connector: polls METAR observations and publishes one Kafka message per new observation.
const { Kafka, logLevel } = require("kafkajs");
const { kafkaConfig, env, first } = require("./kafka");

const STATIONS = env("METAR_STATIONS", "KGTF,KHLN,KLVM,KBIL,KBZN,KCYS,KLAR,KRWL,KCPR,KRIW,KCOD,KMSO,KBTM,KSEA,KHQM,KPSC,KYKM,KGEG,KELN,KPDT,KLAX,KBUR,KOXR,KSAN,KONT,KRAL,KSNA,KSFO,KOAK,KSJC,KHAF,KMCO,KSFB,KDAB,KMLB,KTIX,KLEE,KDED,KPHX,KIWA,KBXK,KINW,KGTR,KHSV,KRMG,PHOG,PHNL,KPIR,KJAN");
const OUTPUT_TOPIC = first(["OUTPUT_TOPIC", "PUBLISH_TOPIC", "KAFKA_TOPIC"], "wx.metar.raw");
const POLL_SECONDS = +env("POLL_SECONDS", "60");
const LOOKBACK_HOURS = +env("LOOKBACK_HOURS", "2");
const UA = env("USER_AGENT", "condense-parametric-demo");

const seen = new Map(); // station|obsTime -> ts, dedupe across polls
const kafka = new Kafka({ ...kafkaConfig("metar-source"), logLevel: logLevel.WARN });
const producer = kafka.producer();

const pk = raw => { const m = /PK WND (\d{3})(\d{2,3})\/(\d{2,4})/.exec(raw || ""); return m ? { dir: +m[1], kt: +m[2], at: m[3] } : null; };

async function poll() {
  const url = `https://aviationweather.gov/api/data/metar?ids=${STATIONS}&format=json&hours=${LOOKBACK_HOURS}`;
  const res = await fetch(url, { headers: { "User-Agent": UA } });
  if (!res.ok) throw new Error(`METAR ${res.status}`);
  const rows = await res.json();
  const msgs = [];
  for (const o of rows) {
    const key = `${o.icaoId}|${o.obsTime}`;
    if (seen.has(key)) continue;
    seen.set(key, Date.now());
    const peak = pk(o.rawOb);
    msgs.push({ key: o.icaoId, value: JSON.stringify({
      source: "metar", station: o.icaoId, name: o.name, lat: o.lat, lon: o.lon,
      obs_time: new Date(o.obsTime * 1000).toISOString(),
      wind_kt: o.wspd ?? null, gust_kt: o.wgst ?? null, peak_wind_kt: peak ? peak.kt : null,
      temp_c: o.temp ?? null, precip_in: o.precip ?? null, raw: o.rawOb,
      ingested_at: new Date().toISOString() }) });
  }
  // keep dedupe cache bounded
  const cut = Date.now() - 6 * 3600e3; for (const [k, t] of seen) if (t < cut) seen.delete(k);
  msgs.sort((a, b) => JSON.parse(a.value).obs_time.localeCompare(JSON.parse(b.value).obs_time));
  if (msgs.length) await producer.send({ topic: OUTPUT_TOPIC, messages: msgs });
  console.log(`${new Date().toISOString()} metar: ${rows.length} rows, ${msgs.length} new -> ${OUTPUT_TOPIC}`);
}

(async () => {
  await producer.connect();
  const loop = async () => { try { await poll(); } catch (e) { console.error("poll failed:", e.message); } setTimeout(loop, POLL_SECONDS * 1000); };
  loop();
})();
process.on("SIGTERM", async () => { await producer.disconnect(); process.exit(0); });
