'use strict';
// corridor-na-alerts-source: Environment Canada and Mexico SMN weather alerts.
// Publishes an alert when it appears or changes, and once with message_type "Cancel" when it ends or expires.
// Each source fails on its own: a failing source warns, keeps its alerts, and the other source carries on.

const { createProducer, env, logEnvRead, pollForever } = require('./lib/kafka');
const { startServer, getJson, getText } = require('./lib/http');
const { parseEc, parseAtom, parseCap, diffAlerts } = require('./alerts');

const EC_URL = 'https://api.weather.gc.ca/collections/weather-alerts/items?f=json&limit=500';
const SMN_URL = 'https://smn.conagua.gob.mx/tools/PHP/feedsmn/cap.php';
const log = (...a) => console.log(new Date().toISOString(), ...a);

async function main() {
  const pollSeconds = Math.max(60, parseInt(env('POLL_SECONDS'), 10) || 300);
  const smnMaxAgeMs = Math.max(1, parseInt(env('SMN_MAX_AGE_HOURS'), 10) || 96) * 3600 * 1000;
  const smnMaxFetch = Math.max(1, parseInt(env('SMN_MAX_FETCH'), 10) || 20);
  const topic = env('OUTPUT_TOPIC', 'wx.alerts.na');
  env('HTTP_PORT');
  const last = new Map();
  const smnCache = new Map(); // CAP url -> { at, alert } for files already read, so each is fetched once
  const state = { last_poll: null, ec: null, smn: null, last_sent: 0 };

  const producer = createProducer('corridor-na-alerts-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'na-alerts', topic, tracked: last.size, smn_files_read: smnCache.size, ...state }) });

  async function ecAlerts(now, ingestedAt) {
    const data = await getJson(EC_URL, { timeoutMs: 40000 });
    if (!data || !Array.isArray(data.features)) throw new Error('unexpected Environment Canada response');
    return parseEc(data, now, ingestedAt);
  }

  async function smnAlerts(now, ingestedAt) {
    const entries = parseAtom(await getText(SMN_URL, { timeoutMs: 30000 }));
    if (!entries.length) throw new Error('SMN index had no entries');
    const recent = entries.filter((e) => { const t = Date.parse(e.updated); return Number.isNaN(t) || now - t <= smnMaxAgeMs; });
    let fetched = 0;
    for (const e of recent) {
      if (smnCache.has(e.url) || fetched >= smnMaxFetch) continue;
      fetched++;
      try {
        const { alert, cancelled } = parseCap(await getText(e.url, { timeoutMs: 30000 }), now, ingestedAt);
        smnCache.set(e.url, { at: now, alert: cancelled ? null : alert });
      } catch (err) {
        log(`WARN SMN file failed, will retry next poll: ${e.url.split('/').pop()}: ${err.message}`);
      }
    }
    const live = new Set(recent.map((e) => e.url));
    for (const url of [...smnCache.keys()]) if (!live.has(url)) smnCache.delete(url); // bounded: only recent files are kept
    // Re-check expiry every poll, using the stored expiry rather than re-fetching.
    const out = [];
    for (const { alert } of smnCache.values()) {
      if (alert && (alert.ends == null || Date.parse(alert.ends) >= now)) out.push({ ...alert, ingested_at: ingestedAt });
    }
    return out;
  }

  pollForever('na-alerts', async () => {
    const now = Date.now();
    const ingestedAt = new Date(now).toISOString();
    const active = [];
    const answered = new Set();
    for (const [name, fn] of [['ec', ecAlerts], ['smn', smnAlerts]]) {
      try {
        active.push(...(await fn(now, ingestedAt)));
        answered.add(name);
        state[name] = 'ok';
      } catch (e) {
        state[name] = 'failed';
        log(`WARN ${name} failed, keeping its alerts: ${e.message}`);
      }
    }
    const messages = diffAlerts(active, answered, last, ingestedAt);
    if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.id, value: m })));
    Object.assign(state, { last_poll: ingestedAt, last_sent: messages.length });
    log(`poll: ec ${active.filter((a) => a.source === 'ec').length} (${state.ec}), smn ${active.filter((a) => a.source === 'smn').length} (${state.smn}), messages ${messages.length}`);
  }, pollSeconds);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}
