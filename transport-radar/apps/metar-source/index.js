'use strict';
// corridor-metar-source: polls aviationweather.gov METARs for every airport in corridors.json
// and publishes new observations to Kafka. Kafka settings come only from environment fields.

const { createProducer, env, logEnvRead, pollForever } = require('./lib/kafka');
const { startServer, httpGet } = require('./lib/http');
const { loadCorridors } = require('./lib/corridors');

const METAR_URL = 'https://aviationweather.gov/api/data/metar';
const CHUNK = 40; // station ids per request, keeps the URL short
const MAX_SEEN = 50000;

const log = (...a) => console.log(new Date().toISOString(), ...a);

// GET one METAR request. 204 or an empty body means no rows. Retries 5xx twice.
async function getRows(url, attempt = 1) {
  let res;
  try {
    res = await httpGet(url, { timeoutMs: 30000, headers: { Accept: 'application/json' } });
  } catch (e) {
    const m = /HTTP (\d+)/.exec(e.message);
    if (m && Number(m[1]) >= 500 && attempt < 3) {
      await new Promise((r) => setTimeout(r, 2000 * attempt));
      return getRows(url, attempt + 1);
    }
    throw e;
  }
  if (res.status === 204) return [];
  const text = await res.text();
  return text.trim() ? JSON.parse(text) : [];
}

function lowestCeilingFt(clouds) {
  if (!Array.isArray(clouds)) return null;
  const bases = clouds
    .filter((c) => c && (c.cover === 'BKN' || c.cover === 'OVC') && Number.isFinite(c.base))
    .map((c) => c.base);
  return bases.length ? Math.min(...bases) : null;
}

function toMessage(o, ingestedAt) {
  if (!o || typeof o !== 'object') return null;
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

async function fetchObservations(stations, get = getRows) {
  const rows = [];
  for (let i = 0; i < stations.length; i += CHUNK) {
    const ids = stations.slice(i, i + CHUNK).join(',');
    try {
      const part = await get(`${METAR_URL}?format=json&hours=2&ids=${ids}`);
      if (Array.isArray(part)) rows.push(...part);
    } catch (e) {
      log('chunk failed, continuing:', e.message); // one bad chunk must not drop the rest
    }
  }
  return rows;
}

// New observations only. `seen` is a Set of "station|obsTime".
function newMessages(rows, seen, ingestedAt) {
  const messages = [];
  for (const o of rows) {
    if (!o) continue;
    const key = `${o.icaoId}|${o.obsTime}`;
    if (seen.has(key)) continue;
    const m = toMessage(o, ingestedAt);
    if (!m) continue;
    seen.add(key);
    messages.push(m);
  }
  return messages;
}

async function main() {
  const pollSeconds = Math.max(10, parseInt(env('POLL_SECONDS'), 10) || 120);
  const topic = env('OUTPUT_TOPIC', 'tr.metar.raw');
  env('CORRIDORS_URL');
  env('HTTP_PORT');
  const seen = new Set();
  const state = { last_poll: null, last_rows: 0, last_new: 0 };

  const producer = createProducer('corridor-metar-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'metar', topic, ...state }) });

  pollForever('metar', async () => {
    const stations = Object.keys((await loadCorridors()).airports);
    const rows = await fetchObservations(stations);
    const messages = newMessages(rows, seen, new Date().toISOString());
    if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.station, value: m })));
    if (seen.size > MAX_SEEN) seen.clear();
    Object.assign(state, { last_poll: new Date().toISOString(), last_rows: rows.length, last_new: messages.length });
    log(`poll: stations ${stations.length}, rows read ${rows.length}, new messages ${messages.length}`);
  }, pollSeconds);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}

module.exports = { toMessage, lowestCeilingFt, newMessages, fetchObservations };
