const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { parseFaaXml, parseMinutes, statusOf } = require('../parse');
const { diff, toMessage } = require('../index');

const fx = (n) => fs.readFileSync(path.join(__dirname, 'fixtures', n), 'utf8');
const coords = { KORD: { lat: 41.98, lon: -87.9 }, KEWR: { lat: 40.69, lon: -74.17 } };

test('parseMinutes handles every phrasing in the feed', () => {
  assert.strictEqual(parseMinutes('16 minutes'), 16);
  assert.strictEqual(parseMinutes('1 hour'), 60);
  assert.strictEqual(parseMinutes('1 hour 5 minutes'), 65);
  assert.strictEqual(parseMinutes('1 hour and 40 minutes'), 100);
  assert.strictEqual(parseMinutes('4 hours and 2 minutes'), 242);
  assert.strictEqual(parseMinutes('12 hours and 55 minutes'), 775);
  assert.strictEqual(parseMinutes(null), null);
  assert.strictEqual(parseMinutes('soon'), null);
});

test('ground stop, ground delay, delay and closure are all parsed', () => {
  const { airports } = parseFaaXml(fx('faa-sample.xml'));
  assert.strictEqual(statusOf(airports.get('KEWR')), 'ground_stop');
  assert.strictEqual(airports.get('KEWR').ground_stop, true);
  const sfo = airports.get('KSFO');
  assert.strictEqual(statusOf(sfo), 'ground_delay');
  assert.strictEqual(sfo.ground_delay_avg_min, 39);
  assert.strictEqual(sfo.ground_delay_max_min, 100);
  assert.strictEqual(airports.get('KFLL').ground_delay_avg_min, 242);
  const ord = airports.get('KORD');
  assert.strictEqual(statusOf(ord), 'delay');
  assert.deepStrictEqual([ord.delay_type, ord.delay_min, ord.delay_max, ord.trend], ['Departure', 16, 30, 'Increasing']);
  assert.strictEqual(statusOf(airports.get('KSNA')), 'closed');
  assert.strictEqual(airports.get('KSNA').closed, true);
});

test('closures that only restrict some traffic ("CLSD TO") are ignored', () => {
  const { airports } = parseFaaXml(fx('faa-sample.xml'));
  assert.ok(!airports.has('KLAX'));
});

test('the worst of arrival and departure delays is kept', () => {
  const mia = parseFaaXml(fx('faa-sample.xml')).airports.get('KMIA');
  assert.strictEqual(mia.delay_type, 'Arrival');
  assert.strictEqual(mia.delay_max, 90);
  assert.strictEqual(mia.reasons.length, 2);
});

test('the real captured feed parses', () => {
  const { airports, updated } = parseFaaXml(fx('faa-live.xml'));
  assert.ok(updated.includes('2026'));
  assert.strictEqual(statusOf(airports.get('KSFO')), 'ground_delay');
  assert.strictEqual(airports.get('KSNA').closed, true);
  assert.ok(!airports.has('KLAX') && !airports.has('KHNL'));
  assert.strictEqual(airports.get('KORD').delay_max, 30);
});

test('messages follow SPEC.md and airports outside corridors.json get null lat and lon', () => {
  const parsed = parseFaaXml(fx('faa-sample.xml'));
  const msgs = diff(parsed, new Map(), coords, 'T');
  const ord = msgs.find((m) => m.id === 'KORD');
  assert.strictEqual(ord.source, 'faa');
  assert.strictEqual(ord.airport, 'KORD');
  assert.strictEqual(ord.lat, 41.98);
  assert.strictEqual(ord.status, 'delay');
  assert.strictEqual(ord.observed_at, '2026-12-18T03:25:16.000Z');
  const sfo = msgs.find((m) => m.id === 'KSFO');
  assert.strictEqual(sfo.lat, null);
  assert.strictEqual(sfo.lon, null);
  for (const k of ['ground_stop', 'ground_delay_avg_min', 'ground_delay_max_min', 'delay_type', 'delay_min', 'delay_max', 'trend', 'closed', 'reasons', 'ingested_at']) assert.ok(k in ord, k);
});

test('publishes only on change, and once as normal when an airport drops off', () => {
  const last = new Map();
  const a = parseFaaXml(fx('faa-sample.xml'));
  assert.strictEqual(diff(a, last, coords, 'T').length, a.airports.size);
  assert.strictEqual(diff(a, last, coords, 'T2').length, 0);

  const b = parseFaaXml(fx('faa-sample.xml'));
  b.airports.get('KORD').delay_max = 60;
  b.airports.delete('KEWR');
  const msgs = diff(b, last, coords, 'T3');
  assert.deepStrictEqual(msgs.map((m) => m.id).sort(), ['KEWR', 'KORD']);
  const gone = msgs.find((m) => m.id === 'KEWR');
  assert.strictEqual(gone.status, 'normal');
  assert.strictEqual(gone.ground_stop, false);
  assert.deepStrictEqual(gone.reasons, []);
  assert.strictEqual(diff(b, last, coords, 'T4').length, 0); // the drop-off is sent once
});

test('empty or junk XML does not throw', () => {
  assert.strictEqual(parseFaaXml('').airports.size, 0);
  assert.strictEqual(parseFaaXml('<html>502</html>').airports.size, 0);
});

test('toMessage clears fields for a normal airport', () => {
  const m = toMessage('KORD', require('../parse').blank(), coords, 'o', 'i');
  assert.strictEqual(m.status, 'normal');
  assert.strictEqual(m.delay_max, null);
});
