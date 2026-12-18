'use strict';
// corridor-faa-airport-status-source: polls the FAA NAS status feed and publishes an airport
// only when its program state changes. An airport that drops off the feed is published once as normal.

const { createProducer, env, logEnvRead, pollForever } = require('./lib/kafka');
const { startServer, getText } = require('./lib/http');
const { loadCorridors } = require('./lib/corridors');
const { parseFaaXml, statusOf, blank } = require('./parse');

const FAA_URL = 'https://nasstatus.faa.gov/api/airport-status-information';
const log = (...a) => console.log(new Date().toISOString(), ...a);

function toMessage(code, st, coords, observedAt, ingestedAt) {
  const c = coords[code];
  return {
    source: 'faa',
    id: code,
    airport: code,
    lat: c ? c.lat : null,
    lon: c ? c.lon : null,
    status: statusOf(st),
    ground_stop: st.ground_stop,
    ground_delay_avg_min: st.ground_delay_avg_min,
    ground_delay_max_min: st.ground_delay_max_min,
    delay_type: st.delay_type,
    delay_min: st.delay_min,
    delay_max: st.delay_max,
    trend: st.trend,
    closed: st.closed,
    reasons: st.reasons,
    observed_at: observedAt,
    ingested_at: ingestedAt,
  };
}

// Compare on the state only, never on timestamps.
const fingerprint = (st) => JSON.stringify(st);

// `last` is a Map of code -> fingerprint of what was last published. Returns the messages to send
// and updates `last`.
function diff(parsed, last, coords, ingestedAt) {
  const observedAt = (parsed.updated && !isNaN(Date.parse(parsed.updated)) ? new Date(parsed.updated) : new Date()).toISOString();
  const messages = [];
  for (const [code, st] of parsed.airports) {
    const fp = fingerprint(st);
    if (last.get(code) === fp) continue;
    last.set(code, fp);
    messages.push(toMessage(code, st, coords, observedAt, ingestedAt));
  }
  for (const code of [...last.keys()]) {
    if (parsed.airports.has(code)) continue;
    last.delete(code);
    messages.push(toMessage(code, blank(), coords, observedAt, ingestedAt)); // status normal, fields cleared
  }
  return messages;
}

async function main() {
  const pollSeconds = Math.max(10, parseInt(env('POLL_SECONDS'), 10) || 120);
  const topic = env('OUTPUT_TOPIC', 'tr.air.status');
  env('CORRIDORS_URL');
  env('HTTP_PORT');
  const last = new Map();
  const state = { last_poll: null, airports_active: 0, last_sent: 0 };

  const producer = createProducer('corridor-faa-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'faa', topic, ...state }) });

  pollForever('faa', async () => {
    const coords = (await loadCorridors()).airports;
    const parsed = parseFaaXml(await getText(FAA_URL, { timeoutMs: 30000 }));
    if (parsed.airports.size === 0 && last.size > 0) {
      // An empty feed after a non-empty one is more likely a bad response than a clean slate.
      log('feed parsed to zero airports, ignoring this poll');
      return;
    }
    const messages = diff(parsed, last, coords, new Date().toISOString());
    if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.id, value: m })));
    Object.assign(state, { last_poll: new Date().toISOString(), airports_active: parsed.airports.size, last_sent: messages.length });
    log(`poll: airports with programs ${parsed.airports.size}, messages ${messages.length}`);
  }, pollSeconds);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}

module.exports = { toMessage, diff };
