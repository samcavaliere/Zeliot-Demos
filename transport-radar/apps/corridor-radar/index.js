'use strict';
// corridor-radar: the Condense transform. Reads the connector topics, keeps a bounded picture of what is
// happening, scores 15 corridors, publishes the ones that changed, and serves the map page (/) and its data (/feed).
//
// REPLAY_FILE=<snapshot json> skips Kafka and serves that file as /feed, so the page can be checked locally.

const fs = require('fs');
const path = require('path');
const { env, first, logEnvRead, kafkaConfig } = require('./lib/kafka');
const { startServer } = require('./lib/http');
const { loadCorridors } = require('./lib/corridors');
const { createState } = require('./state');
const { scoreAll } = require('./score');
const { buildFeed, changedScores } = require('./feed');

const log = (...a) => console.log(new Date().toISOString(), ...a);
const SCORE_DELAY_MS = Math.max(0, Number(process.env.SCORE_DELAY_SECONDS || 30)) * 1000; // wait after new data before scoring
const DEFAULT_INPUTS = 'wx.alerts.raw,wx.alerts.na,tr.metar.raw,tr.air.status,tr.rail.trains,tr.road.events,tr.air.traffic';

const state = createState();
const health = { kafka: 'connecting', replay_done: false, errors: 0, last_error: null };
let latest = null; // { result, takenIso } from the last scoring run
let replaySnapshot = null;

const noteError = (where, e) => {
  health.errors++;
  health.last_error = `${new Date().toISOString()} ${where}: ${(e && e.message) || e}`.slice(0, 300);
  console.error(where, (e && e.message) || e);
};

let page = null;
try { page = fs.readFileSync(path.join(__dirname, 'corridor-radar.html.gz')); } catch (_) { log('no corridor-radar.html.gz next to index.js, serving the feed only'); }

function sendJson(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(body));
}

async function routes(req, res) {
  if (req.method !== 'GET') return false;
  const p = (req.url || '/').split('?')[0];
  if (p === '/feed') {
    if (replaySnapshot) {
      const now = new Date().toISOString(); // a replayed file is served as fresh so the page shows LIVE
      sendJson(res, 200, { ...replaySnapshot, taken: now, recorded: false, stats: { ...replaySnapshot.stats, last_scored: now } });
    } else if (latest) {
      sendJson(res, 200, buildFeed(latest.result, state.stats, latest.takenIso));
    } else {
      sendJson(res, 503, { error: 'warming up, nothing scored yet' }); // the page falls back to its recorded snapshot
    }
    return true;
  }
  if (!page) return false;
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Encoding': 'gzip', 'Cache-Control': 'no-cache' });
  res.end(page);
  return true;
}

// ---- scoring ----

let scoreTimer = null;
let scheduleScoring = () => {}; // set in startKafka once the producer exists: scores shortly after new data

async function runScoring(producer, lastPub, outTopic) {
  scoreTimer = null;
  try {
    const G = await loadCorridors();
    const now = Date.now();
    state.prune(now);
    const result = scoreAll(state, G, now);
    const takenIso = new Date(now).toISOString();
    state.stats.last_scored = takenIso;
    latest = { result, takenIso };
    if (health.replay_done || process.uptime() > 120) { // do not publish half-built scores while catching up
      const msgs = changedScores(result.corridors, lastPub, takenIso);
      if (msgs.length) {
        await producer.send({ topic: outTopic, messages: msgs.map((m) => ({ key: m.corridor, value: JSON.stringify(m) })) });
        state.stats.scores_out += msgs.length;
      }
      log(`Scoring run complete: ${result.corridors.length} corridors, ${msgs.length} published, state ${JSON.stringify(state.counts())}`);
    } else {
      log(`Scoring run complete (catching up, not publishing): state ${JSON.stringify(state.counts())}`);
    }
  } catch (e) {
    noteError('scoring', e);
  }
}

// ---- Kafka ----

async function startKafka() {
  const { Kafka, logLevel } = require('kafkajs');
  const outTopic = env('OUTPUT_TOPIC', 'tr.corridor.scores');
  const dlqTopic = env('DLQ_TOPIC', 'tr.dlq');
  const replayHours = Math.max(0, Number(env('REPLAY_HOURS', '6')));
  const wanted = first(['INPUT_TOPICS', 'SUBSCRIBE_TOPIC', 'INPUT_TOPIC'], DEFAULT_INPUTS).split(',').map((s) => s.trim()).filter(Boolean);
  const groupId = env('GROUP_ID') || `corridor-radar-${Date.now()}`; // fresh per start, state is rebuilt from the replay window
  const kafka = new Kafka({ ...kafkaConfig('corridor-radar'), logLevel: logLevel.WARN });
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId });
  const lastPub = new Map();

  consumer.on(consumer.events.CRASH, (e) => {
    health.kafka = 'error';
    noteError('kafka consumer crash', e.payload && e.payload.error);
    if (e.payload && e.payload.restart === false) { log('consumer will not restart, exiting so Condense restarts the app'); process.exit(1); }
  });
  consumer.on(consumer.events.GROUP_JOIN, () => { health.kafka = 'running'; });
  consumer.on(consumer.events.DISCONNECT, () => { health.kafka = 'disconnected'; });

  await producer.connect();
  await consumer.connect();
  health.kafka = 'joining';

  // Only subscribe to topics that exist, so a topic that is not deployed yet (such as OpenSky) cannot break startup.
  const admin = kafka.admin();
  const targets = []; // { topic, partition, offset }
  const caught = new Map(); // "topic:partition" -> true once replay has reached the end
  let topics = wanted;
  try {
    await admin.connect();
    const existing = new Set(await admin.listTopics());
    const missing = wanted.filter((t) => !existing.has(t));
    if (missing.length) log(`WARN topics not found, not subscribing (restart after creating them): ${missing.join(', ')}`);
    topics = wanted.filter((t) => existing.has(t));
    for (const t of topics) {
      const ends = await admin.fetchTopicOffsets(t);
      const highs = new Map(ends.map((o) => [o.partition, Number(o.offset)]));
      let starts = [];
      try { starts = await admin.fetchTopicOffsetsByTimestamp(t, Date.now() - replayHours * 3600e3); } catch (e) { noteError(`offset lookup for ${t}`, e); }
      const startBy = new Map(starts.map((o) => [o.partition, Number(o.offset)]));
      for (const [partition, high] of highs) {
        // No message after the cut-off (-1) or no lookup: start at the end, never at the beginning of retention.
        const s = startBy.has(partition) && startBy.get(partition) >= 0 ? startBy.get(partition) : high;
        targets.push({ topic: t, partition, offset: String(s) });
        if (s >= high) caught.set(`${t}:${partition}`, true);
      }
    }
    log(`replaying the last ${replayHours} h; start offsets ${JSON.stringify(targets)}`);
  } catch (e) {
    noteError('topic setup', e);
  } finally {
    await admin.disconnect().catch(() => {});
  }
  if (!topics.length) throw new Error('none of the input topics exist');
  if (!targets.length) throw new Error('could not work out replay offsets, refusing to replay from the beginning of retention');

  const checkReplay = () => { if (!health.replay_done && targets.every((t) => caught.get(`${t.topic}:${t.partition}`))) { health.replay_done = true; log('replay caught up'); } };
  checkReplay();
  setTimeout(() => { if (!health.replay_done) { health.replay_done = true; log('replay did not finish in 2 minutes, publishing anyway'); } }, 120000).unref();

  await consumer.subscribe({ topics, fromBeginning: false });
  await consumer.run({
    eachBatch: async ({ batch }) => {
      const dlq = [];
      for (const m of batch.messages) {
        let v;
        try { v = JSON.parse(m.value.toString()); } catch (_) { dlq.push({ key: 'unparseable', value: { reason: 'unparseable', topic: batch.topic, offset: m.offset } }); continue; }
        const r = state.ingest(v, Number(m.timestamp) || Date.now());
        if (r && r.dlq) dlq.push({ key: (v && v.id) || 'bad', value: { reason: r.dlq, topic: batch.topic, record: v } });
      }
      if (dlq.length) { try { await producer.send({ topic: dlqTopic, messages: dlq.map((d) => ({ key: String(d.key), value: JSON.stringify(d.value) })) }); } catch (e) { noteError('dlq send', e); } }
      if (batch.highWatermark && Number(batch.lastOffset()) >= Number(batch.highWatermark) - 1) { caught.set(`${batch.topic}:${batch.partition}`, true); checkReplay(); }
      scheduleScoring();
    },
  });
  for (const t of targets) consumer.seek(t);
  log(`subscribed to ${topics.join(', ')}, publishing to ${outTopic}`);

  const tick = () => runScoring(producer, lastPub, outTopic);
  scheduleScoring = () => { if (!scoreTimer) scoreTimer = setTimeout(tick, SCORE_DELAY_MS); };
  setInterval(tick, 60000).unref(); // at least once a minute, so expired alerts drop off
  setTimeout(tick, Math.min(5000, SCORE_DELAY_MS)).unref(); // a first picture soon after start, even before any data arrives

  process.on('SIGTERM', async () => { try { await consumer.disconnect(); await producer.disconnect(); } finally { process.exit(0); } });
}

// ---- main ----

async function main() {
  const replayFile = env('REPLAY_FILE');
  env('HTTP_PORT'); env('CORRIDORS_URL');
  logEnvRead();
  startServer({
    health: () => ({ started: state.stats.started, last_scored: state.stats.last_scored, counts: state.counts(), kafka: health.kafka, replay_done: health.replay_done, errors: health.errors, last_error: health.last_error, mode: replayFile ? 'replay-file' : 'kafka' }),
    routes,
  });
  process.on('unhandledRejection', (e) => noteError('unhandled', e));
  if (replayFile) {
    replaySnapshot = JSON.parse(fs.readFileSync(replayFile, 'utf8'));
    if (!replaySnapshot || !Array.isArray(replaySnapshot.corridors)) throw new Error('REPLAY_FILE must be a /feed-shaped JSON file with a corridors list');
    log(`REPLAY_FILE mode: serving ${replayFile} as /feed, no Kafka`);
    return;
  }
  await startKafka();
}

if (require.main === module) {
  main().catch((e) => { console.error('fatal:', e.message); process.exit(1); });
}

module.exports = { routes, state, startKafka, setLatestForTest: (v) => { latest = v; } };
