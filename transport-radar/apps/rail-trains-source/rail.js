'use strict';
// Parsing and change rules for the Amtrak (amtraker v3) and VIA Rail feeds. Both are unofficial.

const { haversineKm } = require('./lib/geo');

const MIN_LATE_STEP = 5; // minutes
const MIN_MOVE_KM = 10;

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const minutesBetween = (a, b) => {
  const x = Date.parse(a);
  const y = Date.parse(b);
  return Number.isNaN(x) || Number.isNaN(y) ? null : Math.round((x - y) / 60000);
};
const nonNegative = (n) => Math.max(0, n);

// Amtrak: the last station with status Departed gives dep - schDep; otherwise the first station gives arr - schArr.
function amtrakMinutesLate(stations) {
  if (!Array.isArray(stations) || !stations.length) return 0;
  const departed = stations.filter((s) => s && s.status === 'Departed');
  if (departed.length) {
    const s = departed[departed.length - 1];
    const m = minutesBetween(s.dep, s.schDep);
    if (m != null) return nonNegative(m);
    const a = minutesBetween(s.arr, s.schArr);
    if (a != null) return nonNegative(a);
  }
  const first = stations[0] || {};
  const m = minutesBetween(first.arr, first.schArr);
  return m != null ? nonNegative(m) : 0;
}

// payload: object keyed by train number, each value an array of trains.
function parseAmtrak(payload, ingestedAt) {
  const out = [];
  if (!payload || typeof payload !== 'object') return out;
  for (const list of Object.values(payload)) {
    if (!Array.isArray(list)) continue;
    for (const t of list) {
      try {
        if (!t || t.trainState !== 'Active' || t.provider !== 'Amtrak') continue;
        if (!isNum(t.lat) || !isNum(t.lon)) continue;
        const id = String(t.trainID || `${t.trainNum}`);
        const seen = Date.parse(t.lastValTS || t.updatedAt);
        out.push({
          source: 'amtrak',
          id,
          train: String(t.trainNum),
          route: t.routeName || null,
          lat: t.lat,
          lon: t.lon,
          minutes_late: amtrakMinutesLate(t.stations),
          observed_at: new Date(Number.isNaN(seen) ? Date.now() : seen).toISOString(),
          ingested_at: ingestedAt,
        });
      } catch (_) { /* one bad train never stops the rest */ }
    }
  }
  return out;
}

// VIA: minutes late is diffMin of the last times entry whose eta is "ARR".
function viaMinutesLate(times) {
  if (!Array.isArray(times)) return 0;
  const arr = times.filter((e) => e && e.eta === 'ARR' && isNum(e.diffMin));
  return arr.length ? nonNegative(arr[arr.length - 1].diffMin) : 0;
}

// payload: object keyed like "66 (12-12)".
function parseVia(payload, ingestedAt) {
  const out = [];
  if (!payload || typeof payload !== 'object') return out;
  for (const [key, t] of Object.entries(payload)) {
    try {
      if (!t || t.departed !== true || t.arrived === true) continue;
      const lon = isNum(t.lng) ? t.lng : t.lon; // the feed says lng
      if (!isNum(t.lat) || !isNum(lon)) continue;
      const seen = Date.parse(t.poll);
      out.push({
        source: 'via',
        id: key,
        train: key.split(' ')[0],
        route: t.from && t.to ? `${t.from} - ${t.to}` : null,
        lat: t.lat,
        lon,
        minutes_late: viaMinutesLate(t.times),
        observed_at: new Date(Number.isNaN(seen) ? Date.now() : seen).toISOString(),
        ingested_at: ingestedAt,
      });
    } catch (_) { /* skip */ }
  }
  return out;
}

// `last` is a Map of id -> the last published train. `trains` are the parsed trains of the feeds that
// answered this poll; `answered` is the set of sources that answered ("amtrak", "via"). A train is
// ended only when its own feed answered and it is no longer there.
function diffTrains(trains, answered, last, ingestedAt) {
  const messages = [];
  const now = new Set();
  for (const t of trains) {
    now.add(t.id);
    const prev = last.get(t.id);
    const changed =
      !prev ||
      Math.abs(t.minutes_late - prev.minutes_late) >= MIN_LATE_STEP ||
      haversineKm(t.lat, t.lon, prev.lat, prev.lon) >= MIN_MOVE_KM;
    if (!changed) continue;
    last.set(t.id, t);
    messages.push(t);
  }
  for (const [id, prev] of [...last]) {
    if (now.has(id) || !answered.has(prev.source)) continue;
    last.delete(id);
    messages.push({ source: prev.source, id, status: 'ended', ingested_at: ingestedAt });
  }
  return messages;
}

module.exports = { amtrakMinutesLate, viaMinutesLate, parseAmtrak, parseVia, diffTrains };
