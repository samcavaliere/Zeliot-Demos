const test = require('node:test');
const assert = require('node:assert');
const { amtrakMinutesLate, viaMinutesLate, parseAmtrak, parseVia, diffTrains } = require('../rail');
const amtrak = require('./fixtures/amtrak-sample.json');
const via = require('./fixtures/via-sample.json');

const byId = (list) => Object.fromEntries(list.map((t) => [t.id, t]));

test('Amtrak: only Active Amtrak trains are kept (not Via, Brightline, Predeparture or Completed)', () => {
  const ids = Object.keys(byId(parseAmtrak(amtrak, 'now'))).sort();
  assert.deepStrictEqual(ids, ['2162-17', '41-16', '591-17', '8-17']);
});

test('Amtrak: minutes late come from the last Departed station, never below 0', () => {
  const t = byId(parseAmtrak(amtrak, 'now'));
  assert.strictEqual(t['41-16'].minutes_late, 252);
  assert.strictEqual(t['2162-17'].minutes_late, 7);
  assert.strictEqual(t['8-17'].minutes_late, 0); // 10 minutes early
});

test('Amtrak: with no Departed station, the first station arrival is used', () => {
  const t = byId(parseAmtrak(amtrak, 'now'))['591-17'];
  assert.ok(t.minutes_late >= 0);
  assert.strictEqual(amtrakMinutesLate([{ status: 'Enroute', arr: '2026-12-17T10:20:00-05:00', schArr: '2026-12-17T10:00:00-05:00' }]), 20);
  assert.strictEqual(amtrakMinutesLate([{ status: 'Enroute', arr: '2026-12-17T09:50:00-05:00', schArr: '2026-12-17T10:00:00-05:00' }]), 0);
  assert.strictEqual(amtrakMinutesLate([]), 0);
  assert.strictEqual(amtrakMinutesLate(undefined), 0);
});

test('Amtrak: the last Departed station wins over earlier ones', () => {
  const st = [
    { status: 'Departed', dep: '2026-12-17T10:30:00-05:00', schDep: '2026-12-17T10:00:00-05:00' },
    { status: 'Departed', dep: '2026-12-17T12:05:00-05:00', schDep: '2026-12-17T12:00:00-05:00' },
    { status: 'Enroute', arr: '2026-12-17T14:00:00-05:00', schArr: '2026-12-17T13:00:00-05:00' },
  ];
  assert.strictEqual(amtrakMinutesLate(st), 5);
});

test('Amtrak message shape follows SPEC.md', () => {
  const m = byId(parseAmtrak(amtrak, '2026-12-18T00:00:00.000Z'))['41-16'];
  assert.strictEqual(m.source, 'amtrak');
  assert.strictEqual(m.train, '41');
  assert.strictEqual(typeof m.route, 'string');
  assert.ok(Number.isFinite(m.lat) && Number.isFinite(m.lon));
  assert.strictEqual(m.ingested_at, '2026-12-18T00:00:00.000Z');
  assert.ok(!Number.isNaN(Date.parse(m.observed_at)));
});

test('VIA: only departed, not arrived, with a position', () => {
  const ids = parseVia(via, 'now').map((t) => t.id).sort();
  assert.deepStrictEqual(ids, ['1 (12-16)', '5']);
});

test('VIA: minutes late is diffMin of the last ARR entry, never below 0, and lng is read', () => {
  const t = byId(parseVia(via, 'now'));
  assert.strictEqual(t['5'].minutes_late, 102);
  assert.strictEqual(t['5'].lon, -128.5876);
  assert.strictEqual(t['1 (12-16)'].minutes_late, 0); // diffMin was -31
  assert.strictEqual(t['5'].train, '5');
  assert.strictEqual(t['5'].source, 'via');
  assert.strictEqual(viaMinutesLate([{ eta: 'ARR', diffMin: 10 }, { eta: 'ARR', diffMin: 25 }, { eta: '1h02', diffMin: 99 }]), 25);
  assert.strictEqual(viaMinutesLate([]), 0);
  assert.strictEqual(viaMinutesLate(null), 0);
});

test('junk payloads and junk trains do not throw', () => {
  assert.deepStrictEqual(parseAmtrak(null, 'n'), []);
  assert.deepStrictEqual(parseAmtrak({ 1: 'x', 2: [null, {}, { trainState: 'Active', provider: 'Amtrak' }] }, 'n'), []);
  assert.deepStrictEqual(parseVia('x', 'n'), []);
  assert.deepStrictEqual(parseVia({ a: null, b: { departed: true, lat: 'x' } }, 'n'), []);
});

const train = (o) => ({ source: 'amtrak', id: 'T1', lat: 40, lon: -75, minutes_late: 10, ...o });
const both = new Set(['amtrak', 'via']);

test('change rules: new, 5 minutes, 10 km', () => {
  const last = new Map();
  assert.strictEqual(diffTrains([train()], both, last, 'i').length, 1); // new
  assert.strictEqual(diffTrains([train({ minutes_late: 14 })], both, last, 'i').length, 0); // 4 minutes
  assert.strictEqual(diffTrains([train({ minutes_late: 15 })], both, last, 'i').length, 1); // 5 minutes
  assert.strictEqual(diffTrains([train({ minutes_late: 15, lon: -75.05 })], both, last, 'i').length, 0); // about 4 km
  assert.strictEqual(diffTrains([train({ minutes_late: 15, lon: -75.2 })], both, last, 'i').length, 1); // about 17 km
});

test('movement is measured from the last published position, not the last poll', () => {
  const last = new Map();
  diffTrains([train()], both, last, 'i');
  assert.strictEqual(diffTrains([train({ lon: -75.07 })], both, last, 'i').length, 0); // about 6 km
  assert.strictEqual(diffTrains([train({ lon: -75.14 })], both, last, 'i').length, 1); // about 12 km from the start
});

test('ended is sent once when a train disappears', () => {
  const last = new Map();
  diffTrains([train(), train({ id: 'T2' })], both, last, 'i');
  const msgs = diffTrains([train({ id: 'T2' })], both, last, 'ing');
  assert.deepStrictEqual(msgs, [{ source: 'amtrak', id: 'T1', status: 'ended', ingested_at: 'ing' }]);
  assert.strictEqual(diffTrains([train({ id: 'T2' })], both, last, 'i').length, 0);
});

test('a feed that failed does not end its trains', () => {
  const last = new Map();
  diffTrains([train(), train({ source: 'via', id: '5' })], both, last, 'i');
  // amtrak failed this poll, via answered and still has train 5
  const msgs = diffTrains([train({ source: 'via', id: '5' })], new Set(['via']), last, 'i');
  assert.strictEqual(msgs.length, 0);
  assert.ok(last.has('T1'));
  // via answered without train 5: only that one ends
  const msgs2 = diffTrains([], new Set(['via']), last, 'i');
  assert.deepStrictEqual(msgs2.map((m) => m.id), ['5']);
});
