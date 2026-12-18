const test = require('node:test');
const assert = require('node:assert');
const { toMessage, lowestCeilingFt, newMessages, fetchObservations } = require('../index');
const rows = require('./fixtures/metar-sample.json');

test('toMessage maps the fields in SPEC.md', () => {
  const kden = rows.find((r) => r.icaoId === 'KDEN');
  const m = toMessage(kden, '2026-12-18T00:00:00.000Z');
  assert.strictEqual(m.source, 'metar');
  assert.strictEqual(m.id, 'KDEN');
  assert.strictEqual(m.station, 'KDEN');
  assert.strictEqual(m.flight_category, 'VFR');
  assert.strictEqual(m.visibility_sm, 10); // "10+" becomes a number
  assert.strictEqual(m.wind_kt, 11);
  assert.strictEqual(m.gust_kt, null);
  assert.strictEqual(m.ceiling_ft, null); // FEW and SCT are not a ceiling
  assert.strictEqual(m.observed_at, new Date(kden.obsTime * 1000).toISOString());
  assert.strictEqual(m.ingested_at, '2026-12-18T00:00:00.000Z');
  for (const k of ['lat', 'lon', 'name', 'wx', 'raw']) assert.ok(k in m, k);
});

test('ceiling is the lowest BKN or OVC base', () => {
  assert.strictEqual(lowestCeilingFt([{ cover: 'FEW', base: 500 }, { cover: 'OVC', base: 1200 }, { cover: 'BKN', base: 800 }]), 800);
  assert.strictEqual(lowestCeilingFt([{ cover: 'SCT', base: 500 }]), null);
  assert.strictEqual(lowestCeilingFt(undefined), null);
});

test('bad records are skipped, not thrown', () => {
  assert.strictEqual(toMessage(null, 'x'), null);
  assert.strictEqual(toMessage({ icaoId: 'KXXX' }, 'x'), null); // no obsTime
  assert.strictEqual(toMessage({ icaoId: 'KXXX', obsTime: 'abc' }, 'x'), null);
});

test('same station and obsTime is sent once', () => {
  const seen = new Set();
  const first = newMessages(rows, seen, 'now');
  assert.strictEqual(first.length, rows.length);
  assert.strictEqual(newMessages(rows, seen, 'now').length, 0);
  const changed = rows.map((r) => (r.icaoId === 'KJFK' ? { ...r, obsTime: r.obsTime + 3600 } : r));
  assert.deepStrictEqual(newMessages(changed, seen, 'now').map((m) => m.id), ['KJFK']);
});

test('stations are fetched in chunks of 40 and one failing chunk does not drop the rest', async () => {
  const stations = Array.from({ length: 95 }, (_, i) => 'K' + String(i).padStart(3, '0'));
  const urls = [];
  const get = async (url) => {
    urls.push(url);
    if (urls.length === 2) throw new Error('boom');
    return [{ icaoId: 'KOK' + urls.length }];
  };
  const out = await fetchObservations(stations, get);
  assert.strictEqual(urls.length, 3);
  assert.strictEqual(out.length, 2);
  assert.ok(urls[0].includes('K000') && urls[0].includes('K039') && !urls[0].includes('K040'));
});
