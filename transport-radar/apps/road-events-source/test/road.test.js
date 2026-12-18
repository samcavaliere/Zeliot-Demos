const test = require('node:test');
const assert = require('node:assert');
const { parseFeedList, midpoint, isInterstate, parseWzdx, parseOpen511, open511Impact, diffEvents, DEFAULT_FEED_LIST, DEFAULT_OPEN511_LIST } = require('../road');
const w3 = require('./fixtures/wzdx-3x-sample.json');
const w40 = require('./fixtures/wzdx-40-sample.json');
const w42 = require('./fixtures/wzdx-42-sample.json');
const o511 = require('./fixtures/open511-sample.json');

const NOW = Date.parse('2026-12-18T04:00:00Z'); // the real fixtures were captured around this time
const ids = (l) => l.map((e) => e.id).sort();

test('feed list parsing: name=url pairs, URLs may contain =, junk is ignored', () => {
  const l = parseFeedList('a=https://x.test/f?x=1&y=2, b=https://y.test\nbad, =https://z.test;c=ftp://no');
  assert.deepStrictEqual(l, [{ name: 'a', url: 'https://x.test/f?x=1&y=2' }, { name: 'b', url: 'https://y.test' }]);
  assert.strictEqual(parseFeedList(DEFAULT_FEED_LIST).length, 10);
  assert.strictEqual(parseFeedList(DEFAULT_OPEN511_LIST)[0].url.includes('status=ACTIVE'), true);
});

test('WZDx 4.0: keeps active closed or partly closed events only', () => {
  const out = parseWzdx('indiana', w40, NOW, 'ing');
  // fixture: all-lanes-closed active, two some-lanes-closed active; an expired/future one, unknown, none and alternating are dropped
  assert.deepStrictEqual(ids(out), ['indiana:CARSy-21-1', 'indiana:CARSy-3093-1', 'indiana:CARSy-3488']);
  const closed = out.find((e) => e.id === 'indiana:CARSy-21-1');
  assert.strictEqual(closed.impact, 'all-lanes-closed');
  assert.strictEqual(closed.source, 'wzdx');
  assert.strictEqual(closed.feed, 'indiana');
  assert.strictEqual(closed.road, 'IN 109');
  assert.strictEqual(closed.interstate, false);
  assert.ok(typeof closed.direction === 'string');
  assert.ok(closed.lat > 24 && closed.lat < 50 && closed.lon < -60);
  assert.strictEqual(closed.ingested_at, 'ing');
});

test('WZDx 4.0: interstate flag', () => {
  const out = Object.fromEntries(parseWzdx('indiana', w40, NOW, 'x').map((e) => [e.id, e]));
  assert.strictEqual(out['indiana:CARSy-3488'].interstate, true); // I-94
  assert.strictEqual(out['indiana:CARSy-3093-1'].interstate, false); // IN 25
});

test('WZDx 4.0: events that are not active yet or already over are dropped', () => {
  assert.strictEqual(parseWzdx('indiana', w40, Date.parse('2026-01-01T00:00:00Z'), 'x').length, 0); // all start later
  assert.strictEqual(parseWzdx('indiana', w40, Date.parse('2030-01-01T00:00:00Z'), 'x').length, 0); // all have ended
});

test('WZDx 4.2 (core_details, MultiPoint and LineString)', () => {
  const out = parseWzdx('newengland', w42, NOW, 'x');
  assert.deepStrictEqual(out.map((e) => e.impact).sort(), ['all-lanes-closed', 'some-lanes-closed', 'some-lanes-closed']);
  assert.ok(out.some((e) => e.road === 'I-89' && e.interstate));
  assert.ok(!out.some((e) => e.road === 'I 95')); // inactive
});

test('WZDx 3.x: vehicle_impact and road_names directly in properties, open ended and ended events', () => {
  const out = Object.fromEntries(parseWzdx('x3', w3, NOW, 'x').map((e) => [e.id, e]));
  assert.deepStrictEqual(Object.keys(out).sort(), ['x3:wz3-1', 'x3:wz3-2']); // wz3-3 ended on Dec 5
  assert.strictEqual(out['x3:wz3-1'].interstate, true);
  assert.strictEqual(out['x3:wz3-2'].road, 'US-30');
  assert.strictEqual(out['x3:wz3-2'].end_date, null);
  assert.strictEqual(out['x3:wz3-2'].impact, 'all-lanes-closed');
});

test('midpoint of points, multipoints and lines', () => {
  assert.deepStrictEqual(midpoint({ type: 'Point', coordinates: [-96.5, 42] }), { lon: -96.5, lat: 42 });
  const m = midpoint({ type: 'MultiPoint', coordinates: [[-97, 41], [-97, 41.2]] });
  assert.ok(Math.abs(m.lat - 41.1) < 0.001 && m.lon === -97);
  const l = midpoint({ type: 'LineString', coordinates: [[0, 0], [0, 1], [0, 3]] }); // halfway along the path is lat 1.5
  assert.ok(Math.abs(l.lat - 1.5) < 0.01);
  assert.strictEqual(midpoint(null), null);
  assert.strictEqual(midpoint({ type: 'LineString', coordinates: [] }), null);
});

test('interstate rule: I-xx forms, Highway 1 and Hwy 401', () => {
  for (const n of ['I-35', 'I 95', 'I80', 'Highway 1', 'Hwy 401']) assert.strictEqual(isInterstate([n]), true, n);
  for (const n of ['US 30', 'IN 25', 'Highway 3', 'Idaho St', 'Interstate Rd']) assert.strictEqual(isInterstate([n]), false, n);
  assert.strictEqual(isInterstate(['Main St', 'I-70']), true);
});

test('Open511: CLOSED is all lanes, SOME/SINGLE/ALTERNATING is some lanes, open is skipped', () => {
  assert.strictEqual(open511Impact({ roads: [{ state: 'CLOSED' }] }), 'all-lanes-closed');
  assert.strictEqual(open511Impact({ roads: [{ state: 'ALL_LANES_OPEN' }, { state: 'CLOSED' }] }), 'all-lanes-closed');
  assert.strictEqual(open511Impact({ roads: [{ state: 'SOME_LANES_CLOSED' }] }), 'some-lanes-closed');
  assert.strictEqual(open511Impact({ roads: [{ state: 'SINGLE_LANE_ALTERNATING' }] }), 'some-lanes-closed');
  assert.strictEqual(open511Impact({ roads: [{ state: 'ALTERNATING' }] }), 'some-lanes-closed');
  assert.strictEqual(open511Impact({ roads: [{ state: 'ALL_LANES_OPEN' }] }), null);
  assert.strictEqual(open511Impact({}), null);
});

test('Open511 real sample: closed events within their schedule window', () => {
  const out = parseOpen511('drivebc', o511, NOW, 'ing');
  assert.deepStrictEqual(ids(out), ['drivebc:drivebc.ca/RIDE-102273', 'drivebc:drivebc.ca/RIDE-105567']);
  const e = out[0];
  assert.strictEqual(e.source, 'drivebc');
  assert.strictEqual(e.feed, 'drivebc');
  assert.strictEqual(e.impact, 'all-lanes-closed');
  assert.ok(e.start_date && e.end_date);
  assert.ok(e.lat > 48 && e.lat < 60 && e.lon < -113);
});

test('Open511: schedule window and Highway 1 interstate flag', () => {
  const ev = JSON.parse(JSON.stringify(o511.events.find((x) => x.id.endsWith('RIDE-100556'))));
  ev.roads[0].state = 'SOME_LANES_CLOSED';
  const out = parseOpen511('drivebc', { events: [ev] }, NOW, 'x');
  assert.strictEqual(out.length, 1);
  assert.strictEqual(out[0].impact, 'some-lanes-closed');
  assert.strictEqual(out[0].interstate, true); // Highway 1
  assert.strictEqual(out[0].end_date, null); // open ended
  ev.schedule = { intervals: ['2026-12-20T00:00/2026-12-25T00:00'] }; // starts later
  assert.strictEqual(parseOpen511('drivebc', { events: [ev] }, NOW, 'x').length, 0);
  ev.schedule = { intervals: ['2026-12-01T00:00/2026-12-10T00:00'] }; // already over
  assert.strictEqual(parseOpen511('drivebc', { events: [ev] }, NOW, 'x').length, 0);
  ev.schedule = {}; // no schedule: active
  assert.strictEqual(parseOpen511('drivebc', { events: [ev] }, NOW, 'x').length, 1);
});

test('junk payloads do not throw', () => {
  assert.deepStrictEqual(parseWzdx('f', null, NOW, 'x'), []);
  assert.deepStrictEqual(parseWzdx('f', { features: [null, {}, { id: 1, properties: { vehicle_impact: 'all-lanes-closed' } }] }, NOW, 'x'), []);
  assert.deepStrictEqual(parseOpen511('f', { events: [null, { id: 'a', status: 'ACTIVE', roads: [{ state: 'CLOSED' }] }] }, NOW, 'x'), []);
  assert.deepStrictEqual(parseOpen511('f', 'junk', NOW, 'x'), []);
});

const ev = (o) => ({ source: 'wzdx', id: 'a:1', feed: 'a', impact: 'all-lanes-closed', ...o });

test('new events publish once, an impact change publishes again', () => {
  const last = new Map();
  const all = new Set(['a']);
  assert.strictEqual(diffEvents([ev()], all, last, 'i').length, 1);
  assert.strictEqual(diffEvents([ev()], all, last, 'i').length, 0);
  const m = diffEvents([ev({ impact: 'some-lanes-closed' })], all, last, 'i');
  assert.strictEqual(m.length, 1);
  assert.strictEqual(m[0].impact, 'some-lanes-closed');
});

test('cleared is sent once when an event ends', () => {
  const last = new Map();
  diffEvents([ev(), ev({ id: 'a:2' })], new Set(['a']), last, 'i');
  const m = diffEvents([ev({ id: 'a:2' })], new Set(['a']), last, 'ing');
  assert.deepStrictEqual(m, [{ source: 'wzdx', id: 'a:1', feed: 'a', status: 'cleared', ingested_at: 'ing' }]);
  assert.strictEqual(diffEvents([ev({ id: 'a:2' })], new Set(['a']), last, 'i').length, 0);
});

test('a failing feed never clears its events, and the others still do', () => {
  const last = new Map();
  diffEvents([ev(), ev({ id: 'b:1', feed: 'b' })], new Set(['a', 'b']), last, 'i');
  const m = diffEvents([], new Set(['b']), last, 'i'); // feed a failed, feed b answered with nothing
  assert.deepStrictEqual(m.map((x) => x.id), ['b:1']);
  assert.ok(last.has('a:1'));
});
