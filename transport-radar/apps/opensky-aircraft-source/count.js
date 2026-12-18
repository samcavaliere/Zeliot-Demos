'use strict';
// Count aircraft near each airport from an OpenSky /states/all response.
// A state is an array; the fields used are [5] longitude, [6] latitude, [7] barometric altitude in metres,
// [8] on the ground, [13] geometric altitude in metres.

const { haversineKm } = require('./lib/geo');

const RADIUS_KM = 40;
const MAX_ALT_M = 3000;

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);

// Usable airborne positions only: [lon, lat] for aircraft that are not on the ground and are below MAX_ALT_M.
// An aircraft with no altitude at all is skipped, since it cannot be called low.
function lowAircraft(states) {
  const out = [];
  for (const s of Array.isArray(states) ? states : []) {
    if (!Array.isArray(s) || s[8] === true) continue;
    const lon = s[5];
    const lat = s[6];
    if (!isNum(lon) || !isNum(lat)) continue;
    const alt = isNum(s[7]) ? s[7] : s[13];
    if (!isNum(alt) || alt >= MAX_ALT_M) continue;
    out.push([lon, lat]);
  }
  return out;
}

// airports: { ICAO: { lat, lon, name } }. Returns a Map of ICAO -> count (zero counts included).
function countNear(states, airports) {
  const low = lowAircraft(states);
  const counts = new Map();
  for (const [code, a] of Object.entries(airports || {})) {
    if (!isNum(a.lat) || !isNum(a.lon)) continue;
    const dLat = RADIUS_KM / 110.5; // cheap box first, then the exact distance
    const dLon = RADIUS_KM / (110.5 * Math.max(0.2, Math.cos((a.lat * Math.PI) / 180)));
    let n = 0;
    for (const [lon, lat] of low) {
      if (Math.abs(lat - a.lat) > dLat || Math.abs(lon - a.lon) > dLon) continue;
      if (haversineKm(a.lat, a.lon, lat, lon) <= RADIUS_KM) n++;
    }
    counts.set(code, n);
  }
  return counts;
}

function toMessages(counts, airports, observedAtIso, ingestedAt) {
  return [...counts].map(([code, n]) => ({
    source: 'opensky',
    id: code,
    airport: code,
    lat: airports[code].lat,
    lon: airports[code].lon,
    low_aircraft: n,
    observed_at: observedAtIso,
    ingested_at: ingestedAt,
  }));
}

// Seconds until the next poll. A 429 (anonymous budget used up) backs off to 30 minutes; anything else keeps the pace.
const BACKOFF_SECONDS = 1800;
function nextDelaySeconds(pollSeconds, error) {
  if (error && /HTTP 429/.test(error.message || '')) return Math.max(BACKOFF_SECONDS, pollSeconds);
  return pollSeconds;
}

module.exports = { RADIUS_KM, MAX_ALT_M, lowAircraft, countNear, toMessages, nextDelaySeconds };
