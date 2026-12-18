'use strict';
// Bounded in-memory state for the transform: validates each incoming record, keeps the latest picture per
// alert, airport, train and road event, and counts what it has read. Records it cannot use are returned as
// a reason so the caller can send them to the DLQ.

const SOURCES = ['nws', 'ec', 'smn', 'metar', 'faa', 'amtrak', 'via', 'wzdx', 'drivebc', 'opensky'];
const ALERT_SOURCES = new Set(['nws', 'ec', 'smn']);
const IMPACTS = new Set(['all-lanes-closed', 'some-lanes-closed']);
const TRAIN_MAX_AGE_MS = 3 * 3600 * 1000; // trains are republished as they move; a silent one is gone

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const isStr = (v) => typeof v === 'string' && v.length > 0;
const ms = (s) => { const t = Date.parse(s); return Number.isNaN(t) ? null : t; };

// Drop the oldest entries (Map keeps insertion order) so a Map never grows past max.
function cap(map, max) {
  while (map.size > max) map.delete(map.keys().next().value);
}

function createState({ clock = Date.now, limits = {} } = {}) {
  const L = { alerts: 4000, metar: 1000, faa: 1000, trains: 3000, roads: 15000, traffic: 1000, ...limits };
  const alerts = new Map();
  const metar = new Map();
  const faa = new Map();
  const trains = new Map();
  const roads = new Map();
  const traffic = new Map();
  const stats = {
    started: new Date(clock()).toISOString(),
    last_scored: null,
    scores_out: 0,
    events_in: Object.fromEntries(SOURCES.map((s) => [s, 0])),
    last_seen: Object.fromEntries(SOURCES.map((s) => [s, null])),
  };

  // Returns null when the record was used, or { dlq: reason }.
  function ingest(v, tsMs) {
    if (!v || typeof v !== 'object' || Array.isArray(v)) return { dlq: 'record is not an object' };
    const src = v.source;
    if (!SOURCES.includes(src)) return { dlq: 'unknown source' };
    const ts = isNum(tsMs) ? tsMs : clock();
    let r;
    if (ALERT_SOURCES.has(src)) r = onAlert(v);
    else if (src === 'metar') r = onMetar(v);
    else if (src === 'faa') r = onFaa(v);
    else if (src === 'amtrak' || src === 'via') r = onTrain(v);
    else if (src === 'wzdx' || src === 'drivebc') r = onRoad(v);
    else r = onTraffic(v);
    if (r) return r;
    stats.events_in[src]++;
    const iso = new Date(ts).toISOString();
    if (!stats.last_seen[src] || iso > stats.last_seen[src]) stats.last_seen[src] = iso;
    return null;
  }

  function onAlert(v) {
    if (!isStr(v.id) || !isStr(v.event)) return { dlq: 'alert missing id or event' };
    if (v.message_type === 'Cancel') { alerts.delete(v.id); return null; }
    const ends = ms(v.ends);
    if (ends == null) return { dlq: 'alert missing a valid end time' };
    const fips = Array.isArray(v.county_fips) ? v.county_fips.map(String) : [];
    const polygon = Array.isArray(v.polygon) && v.polygon.length >= 3 ? v.polygon : null;
    if (!fips.length && !polygon) return null; // marine or other zones we cannot place: read, but nothing to score
    if (ends < clock()) { alerts.delete(v.id); return null; } // already over
    alerts.delete(v.id); // re-insert so the newest are last
    alerts.set(v.id, { id: v.id, source: v.source, event: v.event, office: v.office || '', ends: new Date(ends).toISOString(), county_fips: fips, polygon });
    cap(alerts, L.alerts);
    return null;
  }

  function onMetar(v) {
    const id = v.station || v.id;
    if (!isStr(id)) return { dlq: 'metar missing station' };
    const prev = metar.get(id);
    if (prev && v.observed_at && prev.observed_at && v.observed_at < prev.observed_at) return null; // older than what we hold
    metar.set(id, { id, observed_at: v.observed_at || null, flight_category: v.flight_category || null, wx: v.wx || null, gust_kt: isNum(v.gust_kt) ? v.gust_kt : null });
    cap(metar, L.metar);
    return null;
  }

  function onFaa(v) {
    const id = v.airport || v.id;
    if (!isStr(id)) return { dlq: 'faa record missing airport' };
    if (v.status === 'normal') { faa.delete(id); return null; }
    faa.set(id, {
      id,
      ground_stop: !!v.ground_stop,
      ground_delay_avg_min: isNum(v.ground_delay_avg_min) ? v.ground_delay_avg_min : null,
      ground_delay_max_min: isNum(v.ground_delay_max_min) ? v.ground_delay_max_min : null,
      delay_min: isNum(v.delay_min) ? v.delay_min : null,
      delay_max: isNum(v.delay_max) ? v.delay_max : null,
      delay_type: v.delay_type || null,
      trend: v.trend || null,
      closed: !!v.closed,
      reasons: Array.isArray(v.reasons) ? v.reasons.slice(0, 5) : [],
    });
    cap(faa, L.faa);
    return null;
  }

  function onTrain(v) {
    if (!isStr(v.id)) return { dlq: 'train missing id' };
    if (v.status === 'ended') { trains.delete(v.id); return null; }
    if (!isNum(v.lat) || !isNum(v.lon)) return { dlq: 'train missing position' };
    trains.delete(v.id);
    trains.set(v.id, {
      id: v.id, source: v.source, train: String(v.train ?? v.id), route: v.route || null, lat: v.lat, lon: v.lon,
      minutes_late: isNum(v.minutes_late) ? v.minutes_late : 0, seen: ms(v.observed_at) ?? clock(),
    });
    cap(trains, L.trains);
    return null;
  }

  function onRoad(v) {
    if (!isStr(v.id)) return { dlq: 'road event missing id' };
    if (v.status === 'cleared') { roads.delete(v.id); return null; }
    if (!IMPACTS.has(v.impact)) return { dlq: 'road event has an unknown impact' };
    if (!isNum(v.lat) || !isNum(v.lon)) return { dlq: 'road event missing position' };
    roads.delete(v.id);
    roads.set(v.id, {
      id: v.id, source: v.source, feed: v.feed || null, road: v.road || null, impact: v.impact, interstate: !!v.interstate,
      lat: v.lat, lon: v.lon, description: v.description || '', end: ms(v.end_date),
    });
    cap(roads, L.roads);
    return null;
  }

  function onTraffic(v) {
    const id = v.airport || v.id;
    if (!isStr(id) || !isNum(v.low_aircraft)) return { dlq: 'opensky record missing airport or count' };
    traffic.set(id, { airport: id, low_aircraft: v.low_aircraft });
    cap(traffic, L.traffic);
    return null;
  }

  // Remove what has expired, as of `now`. Called before every scoring run.
  function prune(now = clock()) {
    for (const [id, a] of alerts) if (Date.parse(a.ends) < now) alerts.delete(id);
    for (const [id, t] of trains) if (now - t.seen > TRAIN_MAX_AGE_MS) trains.delete(id);
    for (const [id, r] of roads) if (r.end != null && r.end < now) roads.delete(id);
  }

  const counts = () => ({ alerts: alerts.size, metar: metar.size, faa: faa.size, trains: trains.size, roads: roads.size, traffic: traffic.size });

  return { ingest, prune, counts, stats, alerts, metar, faa, trains, roads, traffic };
}

module.exports = { createState, SOURCES };
