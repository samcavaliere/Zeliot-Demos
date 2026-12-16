'use strict';
// corridor-metar-source: polls aviationweather.gov METARs for every airport in corridors.json
// and publishes new observations to Kafka. Kafka settings come only from environment fields.

const UA = 'condense-transport-radar-demo';
const DEFAULT_CORRIDORS_URL =
  'https://raw.githubusercontent.com/samcavaliere/Zeliot-Demos/claude/project-thread-szc4gb/transport-radar/corridors.json';
const METAR_URL = 'https://aviationweather.gov/api/data/metar';
const CORRIDOR_CACHE_MS = 60 * 60 * 1000;
const CHUNK = 40;  // station ids per request, keeps the URL short

const ENV_NAMES = [
  'KAFKA_BROKERS', 'KAFKA_USERNAME', 'KAFKA_PASSWORD', 'KAFKA_SASL_MECHANISM',
  'OUTPUT_TOPIC', 'POLL_SECONDS', 'CORRIDORS_URL',
];

const log = (...a) => console.log(new Date().toISOString(), ...a);

async function getJson(url, attempt = 1) {
  const res = await fetch(url, {
    headers: { 'User-Agent': UA, Accept: 'application/json' },
    signal: AbortSignal.timeout(30000),
  });
  if (res.status >= 500 && attempt < 3) {
    await new Promise((r) => setTimeout(r, 2000 * attempt));
    return getJson(url, attempt + 1);
  }
  if (res.status === 204) return [];
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${url.split('?')[0]}`);
  const text = await res.text();
  return text.trim() ? JSON.parse(text) : [];
}

// ---- corridor file (cached one hour) ----
let corridorCache = { at: 0, stations: [] };
async function stationList(corridorsUrl) {
  if (Date.now() - corridorCache.at < CORRIDOR_CACHE_MS && corridorCache.stations.length) {
    return corridorCache.stations;
  }
  try {
    const data = await getJson(corridorsUrl);
    const stations = Object.keys(data.airports || {});
    if (!stations.length) throw new Error('no airports in corridors file');
    corridorCache = { at: Date.now(), stations };
    log(`corridors loaded: ${stations.length} airports`);
  } catch (e) {
    if (!corridorCache.stations.length) throw e;
    log('corridors refresh failed, using cached list:', e.message);
  }
  return corridorCache.stations;
}

// ---- mapping ----
function lowestCeilingFt(clouds) {
  if (!Array.isArray(clouds)) return null;
  const bases = clouds
    .filter((c) => (c.cover === 'BKN' || c.cover === 'OVC') && Number.isFinite(c.base))
    .map((c) => c.base);
  return bases.length ? Math.min(...bases) : null;
}

function toMessage(o, ingestedAt) {
  const station = o.icaoId;
  const obs = o.obsTime != null ? new Date(Number(o.obsTime) * 1000) : null;
  if (!station || !obs || isNaN(obs)) return null;
  // visib can be a string such as "10+"; keep numbers numeric, pass through otherwise
  const vis = typeof o.visib === 'string' && /^\d+(\.\d+)?\+?$/.test(o.visib) ? parseFloat(o.visib) : o.visib;
  return {
    source: 'metar',
    id: station,
    station,
    name: o.name ?? null,
    lat: o.lat,
    lon: o.lon,
    observed_at: obs.toISOString(),
    flight_category: o.fltCat ?? null,
    visibility_sm: vis ?? null,
    wind_kt: o.wspd ?? null,
    gust_kt: o.wgst ?? null,
    ceiling_ft: lowestCeilingFt(o.clouds),
    wx: o.wxString ?? null,
    raw: o.rawOb ?? null,
    ingested_at: ingestedAt,
  };
}

async function fetchObservations(stations) {
  const rows = [];
  for (let i = 0; i < stations.length; i += CHUNK) {
    const ids = stations.slice(i, i + CHUNK).join(',');
    const url = `${METAR_URL}?format=json&hours=2&ids=${ids}`;
    const part = await getJson(url);
    if (Array.isArray(part)) rows.push(...part);
  }
  return rows;
}

// One poll: returns {rows, messages}. `seen` is a Set of "station|obsTime".
async function pollOnce(corridorsUrl, seen) {
  const stations = await stationList(corridorsUrl);
  const rows = await fetchObservations(stations);
  const ingestedAt = new Date().toISOString();
  const messages = [];
  for (const o of rows) {
    const key = `${o.icaoId}|${o.obsTime}`;
    if (seen.has(key)) continue;
    const m = toMessage(o, ingestedAt);
    if (!m) continue;
    seen.add(key);
    messages.push(m);
  }
  return { rows: rows.length, messages };
}

// ---- main ----
async function main() {
  log('env fields:', ENV_NAMES.join(', '));
  const env = process.env;
  const pollSeconds = Math.max(10, parseInt(env.POLL_SECONDS, 10) || 120);
  const topic = env.OUTPUT_TOPIC || 'tr.metar.raw';
  const corridorsUrl = env.CORRIDORS_URL || DEFAULT_CORRIDORS_URL;
  const seen = new Set();

  let producer = null;
  if (env.KAFKA_BROKERS) {
    const { Kafka, logLevel } = require('kafkajs');
    const mechanism = (env.KAFKA_SASL_MECHANISM || 'scram-sha-512').toLowerCase();
    const kafka = new Kafka({
      clientId: 'corridor-metar-source',
      brokers: env.KAFKA_BROKERS.split(',').map((s) => s.trim()).filter(Boolean),
      ssl: true,
      sasl: env.KAFKA_USERNAME
        ? { mechanism, username: env.KAFKA_USERNAME, password: env.KAFKA_PASSWORD || '' }
        : undefined,
      logLevel: logLevel.WARN,
    });
    producer = kafka.producer();
    await producer.connect();
    log(`kafka connected, topic ${topic}`);
  } else {
    log('KAFKA_BROKERS not set: dry run, messages are logged, not sent');
  }

  const tick = async () => {
    try {
      const { rows, messages } = await pollOnce(corridorsUrl, seen);
      if (messages.length) {
        if (producer) {
          await producer.send({
            topic,
            messages: messages.map((m) => ({ key: m.station, value: JSON.stringify(m) })),
          });
        } else if (process.env.DRY_RUN_SAMPLE !== '0') {
          log('sample message:', JSON.stringify(messages[0]));
        }
      }
      log(`poll: rows read ${rows}, new messages sent ${producer ? messages.length : 0}` +
        (producer ? '' : ` (dry run, ${messages.length} would be sent)`));
    } catch (e) {
      log('poll error:', e.message);
    }
    if (seen.size > 50000) seen.clear();
  };

  await tick();
  setInterval(tick, pollSeconds * 1000);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}

module.exports = { toMessage, lowestCeilingFt, pollOnce };
