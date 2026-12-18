// Exercises startKafka() against a fake kafkajs, because there is no broker in the test environment.
// It checks the app's own logic (topic filtering, replay start offsets, DLQ, scoring, publishing, replay gating),
// not kafkajs itself.
const test = require('node:test');
const assert = require('node:assert');
const Module = require('module');

const calls = { sent: [], seeks: [], subscribed: null, groupId: null, listed: null };
let batchHandler = null;

const fakeKafkajs = {
  logLevel: { WARN: 4 },
  Kafka: class {
    constructor() {}
    producer() { return { connect: async () => {}, disconnect: async () => {}, send: async (m) => { calls.sent.push(m); } }; }
    admin() {
      return {
        connect: async () => {},
        disconnect: async () => {},
        listTopics: async () => ['wx.alerts.raw', 'tr.metar.raw', 'tr.road.events'], // the other input topics are "not deployed"
        fetchTopicOffsets: async (t) => (t === 'wx.alerts.raw' ? [{ partition: 0, offset: '500' }, { partition: 1, offset: '40' }] : [{ partition: 0, offset: '10' }]),
        fetchTopicOffsetsByTimestamp: async (t) => {
          if (t === 'wx.alerts.raw') return [{ partition: 0, offset: '420' }, { partition: 1, offset: '-1' }]; // partition 1 has nothing after the cut-off
          throw new Error('lookup failed'); // the others fail: must fall back to the end, not the beginning
        },
      };
    }
    consumer(o) {
      calls.groupId = o.groupId;
      return {
        events: { CRASH: 'crash', GROUP_JOIN: 'join', DISCONNECT: 'disc' },
        on() {}, connect: async () => {}, disconnect: async () => {},
        subscribe: async (s) => { calls.subscribed = s; },
        run: async ({ eachBatch }) => { batchHandler = eachBatch; },
        seek: (s) => calls.seeks.push(s),
      };
    }
  },
};

const realLoad = Module._load;
Module._load = function (request, ...rest) { return request === 'kafkajs' ? fakeKafkajs : realLoad.call(this, request, ...rest); };

process.env.SCORE_DELAY_SECONDS = '0.05';
process.env.CORRIDORS_URL = 'http://127.0.0.1:1/none.json'; // unreachable: the local corridors.json is used
const { startKafka, state } = require('../index');

const msg = (v, offset) => ({ value: Buffer.from(typeof v === 'string' ? v : JSON.stringify(v)), timestamp: String(Date.now()), offset: String(offset) });
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

test('startup, replay window, DLQ, scoring and publishing', async () => {
  await startKafka();

  assert.match(calls.groupId, /^corridor-radar-\d+$/); // a fresh group per start
  assert.deepStrictEqual(calls.subscribed.topics, ['wx.alerts.raw', 'tr.metar.raw', 'tr.road.events']); // missing topics skipped
  assert.strictEqual(calls.subscribed.fromBeginning, false);
  const seek = Object.fromEntries(calls.seeks.map((s) => [`${s.topic}:${s.partition}`, s.offset]));
  assert.strictEqual(seek['wx.alerts.raw:0'], '420'); // the replay window start
  assert.strictEqual(seek['wx.alerts.raw:1'], '40'); // nothing in the window: the end, not offset 0
  assert.strictEqual(seek['tr.metar.raw:0'], '10'); // lookup failed: the end, never the beginning of retention
  assert.strictEqual(calls.seeks.length, 4);

  // a batch that reaches the high watermark ends the replay
  const t = Date.now() + 3600e3;
  await batchHandler({
    batch: {
      topic: 'wx.alerts.raw', partition: 0, highWatermark: '502', lastOffset: () => '501',
      messages: [
        msg({ source: 'nws', id: 'blz', event: 'Blizzard Warning', office: 'NWS Chicago IL', ends: new Date(t).toISOString(), county_fips: ['17031'] }, 500),
        msg('{not json', 501),
        msg({ source: 'mystery', id: 'x' }, 502),
      ],
    },
  });
  assert.strictEqual(state.alerts.size, 1);
  assert.strictEqual(state.stats.events_in.nws, 1);

  const dlq = calls.sent.filter((m) => m.topic === 'tr.dlq').flatMap((m) => m.messages);
  assert.strictEqual(dlq.length, 2);
  assert.deepStrictEqual(dlq.map((d) => JSON.parse(d.value).reason).sort(), ['unknown source', 'unparseable']);

  await wait(400); // scoring runs shortly after new data
  const scores = calls.sent.filter((m) => m.topic === 'tr.corridor.scores').flatMap((m) => m.messages);
  assert.ok(scores.length >= 1, 'a score was published');
  const body = JSON.parse(scores[0].value);
  assert.strictEqual(body.type, 'corridor.score');
  assert.strictEqual(scores[0].key, body.corridor);
  assert.ok(body.score >= 25 && body.drivers.some((d) => /Blizzard/.test(d.label))); // Blizzard Warning = 35 points of weather
  assert.ok(state.stats.last_scored);
  assert.ok(state.stats.scores_out >= 1);
});
