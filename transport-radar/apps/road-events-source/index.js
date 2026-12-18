'use strict';
// corridor-road-events-source: active lane closures from state WZDx feeds (FEED_LIST) and Open511 (OPEN511_LIST).
// A closure is published when it appears or its impact changes, and once as cleared when it goes away.
// One failing feed never stops the others, and a failing feed never clears its events.

const { createProducer, env, logEnvRead, pollForever } = require('./lib/kafka');
const { startServer, getJson } = require('./lib/http');
const { DEFAULT_FEED_LIST, DEFAULT_OPEN511_LIST, parseFeedList, parseWzdx, parseOpen511, diffEvents } = require('./road');

const log = (...a) => console.log(new Date().toISOString(), ...a);

async function pollFeed(feed, kind, timeoutMs, now, ingestedAt) {
  try {
    const data = await getJson(feed.url, { timeoutMs });
    const events = kind === 'open511' ? parseOpen511(feed.name, data, now, ingestedAt) : parseWzdx(feed.name, data, now, ingestedAt);
    const total = kind === 'open511' ? (data.events || []).length : (data.features || []).length;
    if (total === 0) throw new Error('feed returned no records'); // likely a bad response, not an empty state
    return { name: feed.name, ok: true, events, total };
  } catch (e) {
    log(`WARN ${feed.name} failed, keeping its previous events: ${e.message}`);
    return { name: feed.name, ok: false, events: [], total: 0 };
  }
}

async function main() {
  const pollSeconds = Math.max(60, parseInt(env('POLL_SECONDS'), 10) || 300);
  const timeoutMs = Math.max(5, parseInt(env('FEED_TIMEOUT_SECONDS'), 10) || 20) * 1000;
  const topic = env('OUTPUT_TOPIC', 'tr.road.events');
  const feeds = parseFeedList(env('FEED_LIST', DEFAULT_FEED_LIST)).map((f) => ({ ...f, kind: 'wzdx' }));
  const open511 = parseFeedList(env('OPEN511_LIST', DEFAULT_OPEN511_LIST)).map((f) => ({ ...f, kind: 'open511' }));
  const all = [...feeds, ...open511];
  env('HTTP_PORT');
  log(`feeds: ${all.map((f) => f.name).join(', ')}`);
  const last = new Map();
  const state = { last_poll: null, feeds: {}, last_sent: 0 };

  const producer = createProducer('corridor-road-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'roads', topic, tracked: last.size, ...state }) });

  pollForever('roads', async () => {
    const now = Date.now();
    const ingestedAt = new Date(now).toISOString();
    const results = await Promise.all(all.map((f) => pollFeed(f, f.kind, timeoutMs, now, ingestedAt)));
    const answered = new Set(results.filter((r) => r.ok).map((r) => r.name));
    const events = results.flatMap((r) => r.events);
    const messages = diffEvents(events, answered, last, ingestedAt);
    if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.id, value: m })));
    state.feeds = Object.fromEntries(results.map((r) => [r.name, r.ok ? r.events.length : 'failed']));
    Object.assign(state, { last_poll: ingestedAt, last_sent: messages.length });
    log(`poll: ${results.map((r) => `${r.name}=${r.ok ? r.events.length : 'failed'}`).join(' ')} | messages ${messages.length}`);
  }, pollSeconds);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}
