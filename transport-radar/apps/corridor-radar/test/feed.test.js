const test = require('node:test');
const assert = require('node:assert');
const { buildFeed, changedScores } = require('../feed');
const { createState } = require('../state');
const { scoreAll } = require('../score');
const G = require('../corridors.json');

const NOW = Date.parse('2026-12-18T12:00:00Z');

test('feed has every key SPEC.md lists, with corridors sorted by score', () => {
  const state = createState({ clock: () => NOW });
  state.ingest({ source: 'nws', id: 'a', event: 'Blizzard Warning', office: 'NWS Chicago IL', ends: '2026-12-18T20:00:00Z', county_fips: ['17031'] });
  state.ingest({ source: 'amtrak', id: '5-18', train: '5', route: 'California Zephyr', lat: 41.9, lon: -87.6, minutes_late: 90 });
  state.ingest({ source: 'wzdx', id: 'x:1', feed: 'x', road: 'I-80', impact: 'all-lanes-closed', interstate: true, lat: 41.6, lon: -87.4, description: 'd' });
  state.ingest({ source: 'wzdx', id: 'x:2', feed: 'x', road: 'Elm St', impact: 'all-lanes-closed', interstate: false, lat: 10, lon: -40, description: 'far away' });
  state.ingest({ source: 'opensky', airport: 'KORD', low_aircraft: 12 });
  state.stats.last_scored = new Date(NOW).toISOString();
  const feed = buildFeed(scoreAll(state, G, NOW), state.stats, new Date(NOW).toISOString());

  assert.deepStrictEqual(Object.keys(feed), ['taken', 'stats', 'corridors', 'alerts', 'airports', 'trains', 'roads', 'traffic']);
  assert.deepStrictEqual(Object.keys(feed.stats), ['started', 'last_scored', 'scores_out', 'events_in', 'last_seen']);
  assert.deepStrictEqual(Object.keys(feed.stats.events_in), ['nws', 'ec', 'smn', 'metar', 'faa', 'amtrak', 'via', 'wzdx', 'drivebc', 'opensky']);
  assert.strictEqual(feed.corridors.length, 15);
  const scores = feed.corridors.map((c) => c.score);
  assert.deepStrictEqual(scores, [...scores].sort((a, b) => b - a));
  for (const k of ['id', 'name', 'score', 'level', 'compound', 'modes', 'drivers', 'boundary', 'airports']) assert.ok(k in feed.corridors[0], k);
  assert.deepStrictEqual(feed.corridors[0].boundary.length > 3, true);
  assert.strictEqual(feed.airports.length, Object.keys(G.airports).length); // every corridors.json airport
  assert.strictEqual(feed.roads.length, 1); // only the event inside a corridor
  assert.strictEqual(feed.roads[0].id, 'x:1');
  assert.ok(feed.roads[0].corridor);
  assert.strictEqual(typeof feed.trains[0].corridor, 'string'); // Chicago is inside a corridor
  assert.deepStrictEqual(feed.traffic, [{ airport: 'KORD', low_aircraft: 12 }]);
  assert.deepStrictEqual(Object.keys(feed.alerts[0]).sort(), ['county_fips', 'ends', 'office', 'polygon', 'source', 'event'].sort());
  JSON.stringify(feed); // serialisable
});

const corridor = (id, score, level) => ({ id, name: id, score, level, compound: false, modes: {}, drivers: [] });

test('publishes when the score moves by 3 or more or the level changes', () => {
  const last = new Map();
  assert.strictEqual(changedScores([corridor('a', 2, 'Normal')], last, 't').length, 0); // quiet corridors stay quiet
  let m = changedScores([corridor('a', 30, 'Watch')], last, 't');
  assert.strictEqual(m.length, 1);
  assert.deepStrictEqual([m[0].type, m[0].corridor, m[0].score, m[0].previous_score, m[0].level], ['corridor.score', 'a', 30, 0, 'Watch']);
  assert.strictEqual(changedScores([corridor('a', 32, 'Watch')], last, 't').length, 0); // moved 2
  m = changedScores([corridor('a', 33, 'Watch')], last, 't');
  assert.strictEqual(m.length, 1);
  assert.strictEqual(m[0].previous_score, 30);
  m = changedScores([corridor('a', 49, 'Watch')], last, 't'); // 16 up
  m = changedScores([corridor('a', 50, 'Disrupted')], last, 't'); // moved 1 but crossed a level
  assert.strictEqual(m.length, 1);
  assert.strictEqual(m[0].level, 'Disrupted');
  assert.deepStrictEqual(Object.keys(m[0]).sort(), ['compound', 'corridor', 'decided_at', 'drivers', 'level', 'modes', 'name', 'previous_score', 'score', 'type']);
});
