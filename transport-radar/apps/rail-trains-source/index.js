'use strict';
// corridor-rail-trains-source: Amtrak (amtraker v3) and VIA Rail positions and delays.
// Publishes a train when it is new, 5 or more minutes later or earlier, or 10 km away from where it was last
// published, and once as ended when it disappears. Both feeds are unofficial: a failure warns and continues.

const { createProducer, env, logEnvRead, pollForever } = require('./lib/kafka');
const { startServer, getJson } = require('./lib/http');
const { parseAmtrak, parseVia, diffTrains } = require('./rail');

const AMTRAK_URL = 'https://api-v3.amtraker.com/v3/trains';
const VIA_URL = 'https://tsimobile.viarail.ca/data/allData.json';
const log = (...a) => console.log(new Date().toISOString(), ...a);

async function fetchFeed(name, url, parse, ingestedAt) {
  try {
    const trains = parse(await getJson(url, { timeoutMs: 30000 }), ingestedAt);
    if (trains.length === 0) throw new Error('feed parsed to zero trains'); // more likely a bad response than an empty network
    return { trains, ok: true };
  } catch (e) {
    log(`WARN ${name} feed failed, keeping previous state for it: ${e.message}`);
    return { trains: [], ok: false };
  }
}

async function main() {
  const pollSeconds = Math.max(30, parseInt(env('POLL_SECONDS'), 10) || 180);
  const topic = env('OUTPUT_TOPIC', 'tr.rail.trains');
  env('HTTP_PORT');
  const last = new Map();
  const state = { last_poll: null, amtrak: 0, via: 0, last_sent: 0 };

  const producer = createProducer('corridor-rail-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'rail', topic, tracked: last.size, ...state }) });

  pollForever('rail', async () => {
    const ingestedAt = new Date().toISOString();
    const [am, via] = await Promise.all([
      fetchFeed('amtrak', AMTRAK_URL, parseAmtrak, ingestedAt),
      fetchFeed('via', VIA_URL, parseVia, ingestedAt),
    ]);
    const answered = new Set([am.ok && 'amtrak', via.ok && 'via'].filter(Boolean));
    const messages = diffTrains([...am.trains, ...via.trains], answered, last, ingestedAt);
    if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.id, value: m })));
    Object.assign(state, { last_poll: ingestedAt, amtrak: am.trains.length, via: via.trains.length, last_sent: messages.length });
    log(`poll: amtrak ${am.trains.length}, via ${via.trains.length}, messages ${messages.length}`);
  }, pollSeconds);
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}
