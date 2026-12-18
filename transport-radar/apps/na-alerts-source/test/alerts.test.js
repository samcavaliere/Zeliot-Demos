const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { simplifyRing, largestRing, ringArea, parseEc, parseAtom, parseSmnPolygon, parseCap, diffAlerts, MAX_POINTS } = require('../alerts');

const fx = (n) => fs.readFileSync(path.join(__dirname, 'fixtures', n), 'utf8');
const ec = JSON.parse(fx('ec-sample.json'));
const NOW = Date.parse('2026-12-18T04:00:00Z');

const circle = (n, r = 1, cx = -90, cy = 45) => Array.from({ length: n }, (_, i) => [cx + r * Math.cos((2 * Math.PI * i) / n), cy + r * Math.sin((2 * Math.PI * i) / n)]);
const closed = (ring) => ring[0][0] === ring[ring.length - 1][0] && ring[0][1] === ring[ring.length - 1][1];

test('simplifyRing: a large ring is cut to at most 40 points, stays closed, and keeps its shape', () => {
  const big = circle(2500);
  const r = simplifyRing(big);
  assert.ok(r.length <= MAX_POINTS && r.length >= 8, `got ${r.length}`);
  assert.ok(closed(r));
  assert.ok(Math.abs(ringArea(r) - ringArea(big)) / ringArea(big) < 0.05);
});

test('simplifyRing: small rings are kept, an open ring is closed, bad rings are null', () => {
  const sq = [[0, 0], [1, 0], [1, 1], [0, 1]];
  assert.deepStrictEqual(simplifyRing(sq), [...sq, [0, 0]]);
  assert.strictEqual(simplifyRing([[0, 0], [1, 1]]), null);
  assert.strictEqual(simplifyRing(null), null);
  assert.strictEqual(simplifyRing([[0, 0], [0, 0], [0, 0]]) === null || simplifyRing([[0, 0], [0, 0], [0, 0]]).length <= 4, true);
});

test('simplifyRing: a jagged 12,000 point ring does not blow the stack or the limit', () => {
  const jag = Array.from({ length: 12000 }, (_, i) => [-100 + Math.cos(i / 1900) * 3 + (i % 2) * 0.001, 20 + Math.sin(i / 1900) * 3]);
  const r = simplifyRing(jag);
  assert.ok(r.length <= MAX_POINTS && closed(r));
});

test('largestRing picks by area, not point count', () => {
  const small = circle(300, 0.1);
  const bigger = circle(8, 2);
  assert.strictEqual(largestRing([small, bigger]), bigger);
});

test('Environment Canada: fields follow SPEC.md', () => {
  const out = parseEc(ec, NOW, 'ing');
  assert.strictEqual(out.length, 5);
  const a = out.find((x) => x.event === 'blizzard warning');
  assert.strictEqual(a.source, 'ec');
  assert.ok(a.id.length > 5);
  assert.ok(a.polygon.length <= MAX_POINTS && closed(a.polygon));
  assert.ok(a.polygon.every(([lon, lat]) => lon < -50 && lat > 40)); // [lon, lat] order, Canada
  assert.deepStrictEqual(a.county_fips, []);
  assert.match(a.office, /^Environment Canada, .+ [A-Z]{2}$/); // area name, then province, as on the recorded page
  assert.strictEqual(a.ends, '2026-12-18T18:00:00.000Z');
  assert.ok(a.lat > 40 && a.lon < -50);
  assert.strictEqual(a.ingested_at, 'ing');
});

test('Environment Canada: ended status and past event_end_datetime are skipped', () => {
  const copy = JSON.parse(JSON.stringify(ec));
  copy.features[0].properties.status_en = 'ended';
  copy.features[1].properties.event_end_datetime = '2026-12-17T00:00:00.000Z';
  assert.strictEqual(parseEc(copy, NOW, 'x').length, 3);
  assert.strictEqual(parseEc(ec, Date.parse('2026-12-31T00:00:00Z'), 'x').length, 0); // everything over
});

test('Environment Canada: junk does not throw', () => {
  assert.deepStrictEqual(parseEc(null, NOW, 'x'), []);
  assert.deepStrictEqual(parseEc({ features: [null, {}, { id: 'a', properties: {}, geometry: null }] }, NOW, 'x'), []);
});

test('SMN atom index lists the CAP files', () => {
  const e = parseAtom(fx('smn-atom-sample.xml'));
  assert.strictEqual(e.length, 4);
  assert.ok(e[0].url.endsWith('avisossmn-lluvias-20261217-092710_cap.xml'));
  assert.strictEqual(e[0].updated, '2026-12-17T09:40:00-06:00');
  assert.deepStrictEqual(parseAtom(''), []);
});

test('SMN polygons are lat first and come out as [lon, lat]', () => {
  assert.deepStrictEqual(parseSmnPolygon('21.5,-88.1 21.0,-87.9 20.9,-86.8'), [[-88.1, 21.5], [-87.9, 21.0], [-86.8, 20.9]]);
  assert.deepStrictEqual(parseSmnPolygon('x,y 200,5'), []);
});

test('SMN CAP: small file', () => {
  const { alert, cancelled, expired } = parseCap(fx('smn-cap-517.xml'), NOW, 'ing');
  assert.strictEqual(cancelled, false);
  assert.strictEqual(expired, true); // expired Dec 16
  assert.strictEqual(alert.source, 'smn');
  assert.strictEqual(alert.id, 'avisossmn-lluvias-517');
  assert.strictEqual(alert.event, 'Aviso de Lluvias');
  assert.strictEqual(alert.office, 'SMN');
  assert.ok(alert.polygon.every(([lon, lat]) => lon < -80 && lon > -120 && lat > 14 && lat < 34)); // Mexico, not swapped
  assert.strictEqual(alert.ends, '2026-12-16T12:00:00.000Z');
});

test('SMN CAP: many polygons, the largest is used and simplified to 40 points or fewer', () => {
  const { alert, expired } = parseCap(fx('smn-cap-518.xml'), NOW, 'ing');
  assert.strictEqual(expired, false);
  assert.ok(alert.polygon.length <= MAX_POINTS && closed(alert.polygon));
  assert.ok(alert.polygon.every(([lon, lat]) => lon < -80 && lat > 14 && lat < 34));
  assert.strictEqual(alert.ends, '2026-12-18T12:00:00.000Z');
});

test('SMN CAP: a Cancel message and junk', () => {
  const x = fx('smn-cap-518.xml').replace('<msgType>Alert</msgType>', '<msgType>Cancel</msgType>');
  assert.strictEqual(parseCap(x, NOW, 'x').cancelled, true);
  assert.strictEqual(parseCap('<alert></alert>', NOW, 'x').alert, null);
  assert.strictEqual(parseCap('not xml', NOW, 'x').alert, null);
});

const al = (o) => ({ source: 'ec', id: 'a', event: 'wind warning', ends: 'E1', ...o });

test('new alerts publish once; a changed event or end time publishes again', () => {
  const last = new Map();
  const both = new Set(['ec', 'smn']);
  assert.strictEqual(diffAlerts([al()], both, last, 'i').length, 1);
  assert.strictEqual(diffAlerts([al()], both, last, 'i').length, 0);
  assert.strictEqual(diffAlerts([al({ ends: 'E2' })], both, last, 'i').length, 1);
});

test('Cancel is sent once, with the original fields, when an alert ends', () => {
  const last = new Map();
  const both = new Set(['ec', 'smn']);
  diffAlerts([al(), al({ id: 'b' })], both, last, 'i');
  const m = diffAlerts([al({ id: 'b' })], both, last, 'ing');
  assert.strictEqual(m.length, 1);
  assert.strictEqual(m[0].id, 'a');
  assert.strictEqual(m[0].message_type, 'Cancel');
  assert.strictEqual(m[0].event, 'wind warning');
  assert.strictEqual(m[0].ingested_at, 'ing');
  assert.strictEqual(diffAlerts([al({ id: 'b' })], both, last, 'i').length, 0);
});

test('a failing source never cancels its alerts; the other source still does', () => {
  const last = new Map();
  diffAlerts([al(), al({ id: 's', source: 'smn' })], new Set(['ec', 'smn']), last, 'i');
  const m = diffAlerts([], new Set(['smn']), last, 'i'); // EC failed, SMN answered with nothing
  assert.deepStrictEqual(m.map((x) => x.id), ['s']);
  assert.ok(last.has('a'));
});
