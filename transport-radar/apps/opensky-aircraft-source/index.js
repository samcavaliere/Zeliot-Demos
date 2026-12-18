'use strict';
// corridor-opensky-aircraft-source (optional): counts low, airborne aircraft within 40 km of every corridor
// airport from OpenSky's anonymous API, and publishes one message per airport each poll.
// The anonymous budget is small, so the default poll is 15 minutes and a 429 backs off to 30 minutes.

const { createProducer, env, logEnvRead } = require('./lib/kafka');
const { startServer, getJson } = require('./lib/http');
const { loadCorridors } = require('./lib/corridors');
const { countNear, toMessages, nextDelaySeconds } = require('./count');

const URL = 'https://opensky-network.org/api/states/all?lamin=14&lomin=-135&lamax=60&lomax=-52';
const log = (...a) => console.log(new Date().toISOString(), ...a);

async function main() {
  const pollSeconds = Math.max(60, parseInt(env('POLL_SECONDS'), 10) || 900);
  const topic = env('OUTPUT_TOPIC', 'tr.air.traffic');
  env('CORRIDORS_URL');
  env('HTTP_PORT');
  const state = { last_poll: null, aircraft_seen: 0, airports: 0, next_poll_seconds: pollSeconds, last_error: null };

  const producer = createProducer('corridor-opensky-source');
  await producer.connect();
  logEnvRead();
  startServer({ health: () => ({ source: 'opensky', topic, ...state }) });

  const run = async () => {
    let error = null;
    try {
      const airports = (await loadCorridors()).airports;
      const data = await getJson(URL, { timeoutMs: 40000 });
      if (!data || !Array.isArray(data.states)) throw new Error('unexpected OpenSky response');
      const ingestedAt = new Date().toISOString();
      const observedAt = new Date((Number(data.time) || Date.now() / 1000) * 1000).toISOString();
      const messages = toMessages(countNear(data.states, airports), airports, observedAt, ingestedAt);
      if (messages.length) await producer.send(topic, messages.map((m) => ({ key: m.id, value: m })));
      Object.assign(state, { last_poll: ingestedAt, aircraft_seen: data.states.length, airports: messages.length, last_error: null });
      log(`poll: aircraft ${data.states.length}, airports ${messages.length}, with low traffic ${messages.filter((m) => m.low_aircraft > 0).length}`);
    } catch (e) {
      error = e;
      state.last_error = e.message;
      log(`WARN poll failed: ${e.message}`);
    }
    const delay = nextDelaySeconds(pollSeconds, error);
    if (delay !== pollSeconds) log(`backing off, next poll in ${delay} s`);
    state.next_poll_seconds = delay;
    setTimeout(run, delay * 1000);
  };
  run();
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}
