const test = require('node:test');
const assert = require('node:assert');
const { lowAircraft, countNear, toMessages, nextDelaySeconds, RADIUS_KM, MAX_ALT_M } = require('../count');
const sample = require('./fixtures/opensky-sample.json');
const G = require('../../../corridors.json');

const AP = { KAAA: { lat: 40, lon: -100, name: 'A' }, KBBB: { lat: 60, lon: -100, name: 'B' } };
// [icao, callsign, country, time, last_contact, lon, lat, baro_alt, on_ground, ...]
const st = (o) => ['x', 'C', 'US', 0, 0, 'lon' in o ? o.lon : -100, 'lat' in o ? o.lat : 40, 'alt' in o ? o.alt : 1000, o.ground ?? false, 100, 0, 0, null, 'geo' in o ? o.geo : 1100, '0000', false, 0];

test('real sample: counts match an independent calculation (checked in Python) for three airports', () => {
  const c = countNear(sample.states, G.airports);
  assert.strictEqual(c.get('KORD'), 23);
  assert.strictEqual(c.get('KJFK'), 21);
  assert.strictEqual(c.get('CYYZ'), 5);
  assert.strictEqual(c.size, Object.keys(G.airports).length); // zero counts are included
});

test('airborne below 3000 m within 40 km counts; the edges do not', () => {
  const at = (km) => ({ lat: 40 + km / 111.19 }); // due north of the airport
  const n = (s) => countNear(s, AP).get('KAAA');
  assert.strictEqual(n([st({})]), 1);
  assert.strictEqual(n([st(at(39))]), 1);
  assert.strictEqual(n([st(at(41))]), 0);
  assert.strictEqual(n([st({ alt: 2999 })]), 1);
  assert.strictEqual(n([st({ alt: 3000 })]), 0);
  assert.strictEqual(n([st({ ground: true })]), 0);
  assert.strictEqual(RADIUS_KM, 40);
  assert.strictEqual(MAX_ALT_M, 3000);
});

test('altitude falls back to geometric altitude, and no altitude at all is skipped', () => {
  assert.strictEqual(countNear([st({ alt: null, geo: 500 })], AP).get('KAAA'), 1);
  assert.strictEqual(countNear([st({ alt: null, geo: 5000 })], AP).get('KAAA'), 0);
  assert.strictEqual(countNear([st({ alt: null, geo: null })], AP).get('KAAA'), 0);
});

test('longitude is scaled by latitude, so the circle is a circle at 60 degrees north', () => {
  const dLon = 30 / (111.19 * Math.cos((60 * Math.PI) / 180)); // 30 km east at 60 N
  assert.strictEqual(countNear([st({ lat: 60, lon: -100 + dLon })], AP).get('KBBB'), 1);
  assert.strictEqual(countNear([st({ lat: 60, lon: -100 + dLon * 1.5 })], AP).get('KBBB'), 0); // about 45 km
});

test('junk states never throw', () => {
  const junk = [null, 'x', [], [1, 2], st({ lon: null }), st({ lat: 'a' }), { not: 'an array' }];
  assert.strictEqual(countNear(junk, AP).get('KAAA'), 0);
  assert.deepStrictEqual(lowAircraft(null), []);
  assert.strictEqual(countNear(null, AP).get('KAAA'), 0);
  assert.strictEqual(countNear([st({})], { KX: { lat: null, lon: null } }).size, 0);
});

test('messages follow SPEC.md', () => {
  const msgs = toMessages(new Map([['KAAA', 3], ['KBBB', 0]]), AP, '2026-12-18T04:00:00.000Z', 'ing');
  assert.deepStrictEqual(msgs[0], { source: 'opensky', id: 'KAAA', airport: 'KAAA', lat: 40, lon: -100, low_aircraft: 3, observed_at: '2026-12-18T04:00:00.000Z', ingested_at: 'ing' });
  assert.strictEqual(msgs[1].low_aircraft, 0);
});

test('a 429 backs off to 30 minutes, other failures keep the pace', () => {
  assert.strictEqual(nextDelaySeconds(900, null), 900);
  assert.strictEqual(nextDelaySeconds(900, new Error('HTTP 429 for https://opensky-network.org/api/states/all')), 1800);
  assert.strictEqual(nextDelaySeconds(900, new Error('HTTP 503 for x')), 900);
  assert.strictEqual(nextDelaySeconds(900, new Error('fetch failed')), 900);
  assert.strictEqual(nextDelaySeconds(3600, new Error('HTTP 429 for x')), 3600); // never faster than asked
});
