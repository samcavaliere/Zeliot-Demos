// Feeds the recorded snapshot's raw inputs (page/data/compact.json and extra.json) through the real
// ingest and scoring code and checks the result equals page/score.py's output (page/data/snapshot.json,
// written by `python3 page/score.py`).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { createState } = require('../state');
const { scoreAll, pyRound } = require('../score');

const root = path.join(__dirname, '..', '..', '..');
const read = (...p) => JSON.parse(fs.readFileSync(path.join(root, ...p), 'utf8'));
const G = read('corridors.json');
const C = read('page', 'data', 'compact.json');
const X = read('page', 'data', 'extra.json');
const snap = read('page', 'data', 'snapshot.json');

const TAKEN = Date.parse(C.taken);
// The recorded snapshot kept each alert's end as local clock time with the offset cut off ("2026-12-12T19:00").
// Read as UTC, two alerts that were still in force look expired, so never let an end fall before the snapshot time.
const z = (s) => new Date(Math.max(Date.parse(s + ':00Z'), TAKEN + 3600e3)).toISOString();

function messages() {
  const out = [];
  C.A.forEach((a, i) => out.push({ source: 'nws', id: `nws${i}`, event: a[0], county_fips: a[1].split(' '), ends: z(a[2]), office: 'NWS ' + a[3], polygon: null }));
  X.EC.forEach((a, i) => out.push({ source: 'ec', id: `ec${i}`, event: a[0], county_fips: [], polygon: a[4], ends: z(a[3]), office: `Environment Canada, ${a[1]} ${a[2]}` }));
  for (const m of [...C.M, ...X.M]) out.push({ source: 'metar', id: m[0], station: m[0], flight_category: m[1], wx: m[2], gust_kt: m[3], observed_at: C.taken });
  for (const f of C.F) out.push({ source: 'faa', id: f.airport, ...f });
  for (const t of C.T) out.push({ source: 'amtrak', id: t[0], train: t[0].split('-')[0], route: t[1], lat: t[2], lon: t[3], minutes_late: t[4], observed_at: C.taken });
  for (const t of X.VIA) out.push({ source: 'via', id: t[0], train: t[0].slice(3), route: t[1], lat: t[2], lon: t[3], minutes_late: t[4], observed_at: C.taken });
  [...C.R, ...X.BC].forEach((r, i) => {
    const road = r[1].trim();
    const interstate = /^I[- ]?\d/.test(road) || /^(Highway 1|Hwy 401|Highway 401)$/.test(road);
    out.push({ source: r[0] === 'drivebc' ? 'drivebc' : 'wzdx', id: `${r[0]}:${i}`, feed: r[0], road, impact: r[2] === 'a' ? 'all-lanes-closed' : 'some-lanes-closed', interstate, description: r[5].trim(), lat: r[3], lon: r[4] });
  });
  return out;
}

function run() {
  const state = createState({ clock: () => TAKEN });
  for (const m of messages()) assert.strictEqual(state.ingest(m, TAKEN), null, JSON.stringify(m).slice(0, 120));
  return scoreAll(state, G, TAKEN);
}

test('every recorded corridor scores exactly as page/score.py does', () => {
  const mine = Object.fromEntries(run().corridors.map((c) => [c.id, c]));
  assert.strictEqual(snap.corridors.length, 15);
  for (const want of snap.corridors) {
    const got = mine[want.id];
    assert.ok(got, want.id);
    assert.strictEqual(got.score, want.score, `${want.id} score`);
    assert.strictEqual(got.level, want.level, `${want.id} level`);
    assert.strictEqual(got.compound, want.compound, `${want.id} compound`);
    assert.deepStrictEqual(got.modes, want.modes, `${want.id} modes`);
    assert.deepStrictEqual(got.drivers, want.drivers, `${want.id} drivers`);
    assert.deepStrictEqual(got.airports, want.airports, `${want.id} airports`);
  }
});

test('airports, trains and road events match the snapshot too', () => {
  const r = run();
  const air = Object.fromEntries(r.airports.map((a) => [a.id, a]));
  assert.strictEqual(r.airports.length, snap.airports.length);
  for (const w of snap.airports) assert.deepStrictEqual(air[w.id], w, w.id);

  const tr = Object.fromEntries(r.trains.map((t) => [t.id, t]));
  assert.strictEqual(r.trains.length, snap.trains.length);
  for (const w of snap.trains) assert.deepStrictEqual(tr[w.id], w, w.id);

  // the snapshot lists every road event; the feed lists only those inside a corridor
  const rd = Object.fromEntries(r.roads.map((x) => [x.id, x]));
  const inCorridor = snap.roads.filter((x) => x.corridor);
  assert.strictEqual(r.roads.length, inCorridor.length);
  for (const { feed, ...w } of inCorridor) assert.deepStrictEqual(rd[w.id], w, w.id); // /feed does not carry the feed name
});

test('pyRound rounds halves to even like Python', () => {
  assert.strictEqual(pyRound(24.5), 24);
  assert.strictEqual(pyRound(25.5), 26);
  assert.strictEqual(pyRound(0.25, 1), 0.2);
  assert.strictEqual(pyRound(0.35, 1), 0.4);
  assert.strictEqual(pyRound(18.34, 1), 18.3);
  assert.strictEqual(pyRound(99.6), 100);
});
