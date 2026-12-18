const test = require('node:test');
const assert = require('node:assert');
const { createState } = require('../state');

const NOW = Date.parse('2026-12-18T12:00:00Z');
const mk = (limits) => createState({ clock: () => NOW, limits });
const nws = (o) => ({ source: 'nws', id: 'a1', event: 'Wind Advisory', office: 'NWS X', ends: '2026-12-18T18:00:00Z', county_fips: ['01001'], polygon: null, ...o });

test('counts events_in and last_seen per source', () => {
  const s = mk();
  assert.strictEqual(s.ingest(nws(), NOW - 5000), null);
  assert.strictEqual(s.ingest(nws({ id: 'a2' }), NOW - 1000), null);
  assert.strictEqual(s.ingest(nws({ id: 'a3' }), NOW - 9000), null);
  assert.strictEqual(s.stats.events_in.nws, 3);
  assert.strictEqual(s.stats.events_in.metar, 0);
  assert.strictEqual(s.stats.last_seen.nws, new Date(NOW - 1000).toISOString());
  assert.strictEqual(s.stats.last_seen.faa, null);
  assert.strictEqual(Object.keys(s.stats.events_in).length, 10);
});

test('unusable records come back with a reason and are not counted', () => {
  const s = mk();
  for (const bad of [null, 'x', [], {}, { source: 'nope' },
    nws({ id: undefined }), nws({ event: '' }), nws({ ends: 'soon' }),
    { source: 'metar' }, { source: 'faa' }, { source: 'amtrak', id: 't' }, { source: 'wzdx', id: 'r', impact: 'all-lanes-open', lat: 1, lon: 1 },
    { source: 'wzdx', id: 'r', impact: 'all-lanes-closed' }, { source: 'opensky', airport: 'KORD' }]) {
    const r = s.ingest(bad);
    assert.ok(r && typeof r.dlq === 'string' && r.dlq.length > 3, JSON.stringify(bad));
  }
  assert.strictEqual(Object.values(s.stats.events_in).reduce((a, b) => a + b, 0), 0);
});

test('alerts: stored, replaced by id, cancelled, expired alerts ignored', () => {
  const s = mk();
  s.ingest(nws());
  s.ingest(nws({ event: 'High Wind Warning' }));
  assert.strictEqual(s.alerts.size, 1);
  assert.strictEqual(s.alerts.get('a1').event, 'High Wind Warning');
  s.ingest(nws({ message_type: 'Cancel' }));
  assert.strictEqual(s.alerts.size, 0);
  assert.strictEqual(s.ingest(nws({ ends: '2026-12-18T11:00:00Z' })), null); // already over: read, not kept
  assert.strictEqual(s.alerts.size, 0);
  assert.strictEqual(s.ingest(nws({ county_fips: [], polygon: null })), null); // cannot be placed: read, not kept
  assert.strictEqual(s.alerts.size, 0);
});

test('alerts: Canada and Mexico alerts with only a polygon are kept', () => {
  const s = mk();
  const poly = [[-80, 44], [-79, 44], [-79, 45], [-80, 44]];
  s.ingest({ source: 'ec', id: 'e1', event: 'wind warning', office: 'EC', ends: '2026-12-18T20:00:00Z', polygon: poly, county_fips: [] });
  s.ingest({ source: 'smn', id: 'm1', event: 'Aviso de Lluvias', office: 'SMN', ends: '2026-12-18T20:00:00Z', polygon: poly, county_fips: [] });
  assert.strictEqual(s.alerts.size, 2);
  assert.strictEqual(s.stats.events_in.ec, 1);
  assert.strictEqual(s.stats.events_in.smn, 1);
});

test('prune drops alerts that end, silent trains and road events past their end date', () => {
  const s = mk();
  s.ingest(nws({ ends: '2026-12-18T13:30:00Z' }));
  s.ingest({ source: 'amtrak', id: 't1', lat: 40, lon: -75, minutes_late: 5, observed_at: new Date(NOW - 4 * 3600e3).toISOString() });
  s.ingest({ source: 'amtrak', id: 't2', lat: 40, lon: -75, minutes_late: 5, observed_at: new Date(NOW - 60e3).toISOString() });
  s.ingest({ source: 'wzdx', id: 'r1', impact: 'all-lanes-closed', lat: 40, lon: -75, end_date: '2026-12-18T13:00:00Z' });
  s.ingest({ source: 'wzdx', id: 'r2', impact: 'all-lanes-closed', lat: 40, lon: -75, end_date: null });
  s.prune(NOW + 2 * 3600e3); // two hours on: the alert and r1 have ended, t1 has been silent for 6 h, t2 for 2 h
  assert.strictEqual(s.alerts.size, 0);
  assert.deepStrictEqual([...s.trains.keys()], ['t2']);
  assert.deepStrictEqual([...s.roads.keys()], ['r2']);
});

test('ended trains, cleared road events and normal airports are removed', () => {
  const s = mk();
  s.ingest({ source: 'amtrak', id: 't1', lat: 40, lon: -75, minutes_late: 5 });
  s.ingest({ source: 'amtrak', id: 't1', status: 'ended' });
  assert.strictEqual(s.trains.size, 0);
  s.ingest({ source: 'wzdx', id: 'r1', impact: 'some-lanes-closed', lat: 40, lon: -75 });
  s.ingest({ source: 'wzdx', id: 'r1', status: 'cleared' });
  assert.strictEqual(s.roads.size, 0);
  s.ingest({ source: 'faa', id: 'KORD', airport: 'KORD', status: 'delay', delay_max: 30 });
  assert.strictEqual(s.faa.get('KORD').delay_max, 30);
  s.ingest({ source: 'faa', id: 'KORD', airport: 'KORD', status: 'normal' });
  assert.strictEqual(s.faa.size, 0);
});

test('an older METAR never replaces a newer one', () => {
  const s = mk();
  s.ingest({ source: 'metar', id: 'KORD', station: 'KORD', flight_category: 'IFR', observed_at: '2026-12-18T11:00:00Z' });
  s.ingest({ source: 'metar', id: 'KORD', station: 'KORD', flight_category: 'VFR', observed_at: '2026-12-18T10:00:00Z' });
  assert.strictEqual(s.metar.get('KORD').flight_category, 'IFR');
  s.ingest({ source: 'metar', id: 'KORD', station: 'KORD', flight_category: 'LIFR', observed_at: '2026-12-18T12:00:00Z' });
  assert.strictEqual(s.metar.get('KORD').flight_category, 'LIFR');
});

test('every map is bounded', () => {
  const s = mk({ alerts: 5, trains: 5, roads: 5, metar: 5, faa: 5, traffic: 5 });
  for (let i = 0; i < 50; i++) {
    s.ingest(nws({ id: 'a' + i }));
    s.ingest({ source: 'amtrak', id: 't' + i, lat: 40, lon: -75 });
    s.ingest({ source: 'wzdx', id: 'r' + i, impact: 'all-lanes-closed', lat: 40, lon: -75 });
    s.ingest({ source: 'metar', id: 'K' + i, station: 'K' + i });
    s.ingest({ source: 'faa', id: 'F' + i, airport: 'F' + i, status: 'delay', delay_max: 20 });
    s.ingest({ source: 'opensky', airport: 'O' + i, low_aircraft: 3 });
  }
  assert.deepStrictEqual(s.counts(), { alerts: 5, metar: 5, faa: 5, trains: 5, roads: 5, traffic: 5 });
  assert.ok(s.alerts.has('a49') && !s.alerts.has('a0')); // the newest are kept
});
