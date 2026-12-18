'use strict';
// Parsing for WZDx GeoJSON feeds (3.x and 4.x) and Open511 events, plus the change rules.

const { haversineKm } = require('./lib/geo');

const DEFAULT_FEED_LIST = [
  'iowa=https://iowa-atms.cloud-q-free.com/api/rest/dataprism/wzdx/wzdxfeed',
  'minnesota=https://mn.carsprogram.org/carsapi_v1/api/wzdx',
  'maryland=https://filter.ritis.org/wzdx_v4.1/mdot.geojson',
  'washington=https://wzdx.wsdot.wa.gov/api/v4/WorkZoneFeed',
  'kentucky=https://storage.googleapis.com/kytc-its-2020-openrecords/public/feeds/WZDx/kytc_wzdx_v4.1.geojson',
  'newjersey=https://smartworkzones.njit.edu/nj/wzdx',
  'kansas=https://ks.carsprogram.org/carsapi_v1/api/wzdx',
  'indiana=https://in.carsprogram.org/carsapi_v1/api/wzdx',
  'florida=https://api.depot.fdot.gov/wzdx-latest',
  'newengland=https://api.dx.ne-compass.com/wzdx-latest/',
].join('\n');
const DEFAULT_OPEN511_LIST = 'drivebc=https://api.open511.gov.bc.ca/events?format=json&status=ACTIVE&limit=500';

// "name=url" pairs separated by commas, semicolons or new lines. Only the first "=" splits, so URLs may contain "=".
function parseFeedList(text) {
  const out = [];
  for (const part of String(text || '').split(/[\n,;]+/)) {
    const s = part.trim();
    const i = s.indexOf('=');
    if (i < 1) continue;
    const name = s.slice(0, i).trim();
    const url = s.slice(i + 1).trim();
    if (name && /^https?:\/\//.test(url)) out.push({ name, url });
  }
  return out;
}

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const dateOrNull = (s) => { const t = Date.parse(s); return Number.isNaN(t) ? null : t; };

// Point at half the path length. Works for Point, MultiPoint, LineString, MultiLineString and Polygon rings.
function midpoint(geometry) {
  if (!geometry || !geometry.coordinates) return null;
  let pts = [];
  const walk = (c) => {
    if (Array.isArray(c) && c.length >= 2 && isNum(c[0]) && isNum(c[1])) pts.push([c[0], c[1]]);
    else if (Array.isArray(c)) c.forEach(walk);
  };
  walk(geometry.coordinates);
  if (!pts.length) return null;
  if (pts.length === 1) return { lon: pts[0][0], lat: pts[0][1] };
  const seg = [];
  let total = 0;
  for (let i = 1; i < pts.length; i++) {
    const d = haversineKm(pts[i - 1][1], pts[i - 1][0], pts[i][1], pts[i][0]);
    seg.push(d);
    total += d;
  }
  if (total === 0) return { lon: pts[0][0], lat: pts[0][1] };
  let half = total / 2;
  for (let i = 0; i < seg.length; i++) {
    if (half <= seg[i] || i === seg.length - 1) {
      const f = seg[i] ? half / seg[i] : 0;
      return { lon: pts[i][0] + (pts[i + 1][0] - pts[i][0]) * f, lat: pts[i][1] + (pts[i + 1][1] - pts[i][1]) * f };
    }
    half -= seg[i];
  }
  return null;
}

const INTERSTATE = /^I[- ]?\d/i;
const CANADA_TRUNK = /^(Highway 1|Hwy 1|Highway 401|Hwy 401)$/i;
const isInterstate = (names) => names.some((n) => INTERSTATE.test(n.trim()) || CANADA_TRUNK.test(n.trim()));

const clip = (s, n = 300) => (typeof s === 'string' ? (s.length > n ? s.slice(0, n - 1) + '.' : s) : null);

// WZDx 3.x keeps vehicle_impact and road_names in properties; 4.x moves some under core_details.
function wzdxImpact(p) {
  const v = (p.vehicle_impact || (p.core_details && p.core_details.vehicle_impact) || '').toString();
  return v === 'all-lanes-closed' || v === 'some-lanes-closed' ? v : null;
}

function wzdxActive(p, now) {
  const s = dateOrNull(p.start_date);
  const e = dateOrNull(p.end_date);
  return (s == null || s <= now) && (e == null || e >= now);
}

function parseWzdx(feed, geojson, now, ingestedAt) {
  const out = [];
  const features = geojson && Array.isArray(geojson.features) ? geojson.features : [];
  for (const f of features) {
    try {
      const p = (f && f.properties) || {};
      const impact = wzdxImpact(p);
      if (!impact || !wzdxActive(p, now)) continue;
      const cd = p.core_details || {};
      const names = (cd.road_names || p.road_names || []).filter(Boolean).map(String);
      const mid = midpoint(f.geometry);
      if (!mid || f.id == null) continue;
      const upd = dateOrNull(cd.update_date || p.update_date);
      out.push({
        source: 'wzdx',
        id: `${feed}:${f.id}`,
        feed,
        road: names[0] || null,
        direction: cd.direction || p.direction || null,
        impact,
        interstate: isInterstate(names),
        description: clip(cd.description || p.description),
        start_date: p.start_date || null,
        end_date: p.end_date || null,
        lat: mid.lat,
        lon: mid.lon,
        observed_at: new Date(upd == null ? now : upd).toISOString(),
        ingested_at: ingestedAt,
      });
    } catch (_) { /* one bad feature never stops the rest */ }
  }
  return out;
}

// Open511 schedule.intervals look like "2026-09-15T05:00/2026-12-31T14:00" or "2026-07-14T21:44/" (open ended).
// Times without an offset are read as UTC. No intervals at all means the event is active.
function open511Window(ev, now) {
  const ints = ev.schedule && Array.isArray(ev.schedule.intervals) ? ev.schedule.intervals : [];
  if (!ints.length) return { active: true, start: null, end: null };
  let best = null;
  for (const iv of ints) {
    const [a, b] = String(iv).split('/');
    const withZone = (x) => (x && !/(Z|[+-]\d\d:?\d\d)$/.test(x) ? x + 'Z' : x);
    const s = dateOrNull(withZone(a));
    const e = b ? dateOrNull(withZone(b)) : null;
    if ((s == null || s <= now) && (e == null || e >= now)) { best = { active: true, start: a || null, end: b || null }; break; }
  }
  return best || { active: false, start: null, end: null };
}

function open511Impact(ev) {
  const states = (ev.roads || []).map((r) => String((r && r.state) || '').toUpperCase());
  if (states.some((s) => s === 'CLOSED' || s === 'ALL_LANES_CLOSED')) return 'all-lanes-closed';
  if (states.some((s) => /SOME|SINGLE|ALTERNATING/.test(s))) return 'some-lanes-closed';
  return null;
}

function parseOpen511(feed, payload, now, ingestedAt) {
  const out = [];
  const events = payload && Array.isArray(payload.events) ? payload.events : [];
  for (const ev of events) {
    try {
      if (!ev || ev.status !== 'ACTIVE') continue;
      const impact = open511Impact(ev);
      if (!impact) continue;
      const win = open511Window(ev, now);
      if (!win.active) continue;
      const mid = midpoint(ev.geography);
      if (!mid || !ev.id) continue;
      const names = (ev.roads || []).map((r) => r && r.name).filter(Boolean).map(String);
      const upd = dateOrNull(ev.updated);
      out.push({
        source: 'drivebc',
        id: `${feed}:${ev.id}`,
        feed,
        road: names[0] || null,
        direction: (ev.roads && ev.roads[0] && ev.roads[0].direction) || null,
        impact,
        interstate: isInterstate(names),
        description: clip(ev.description || ev.headline),
        start_date: win.start,
        end_date: win.end,
        lat: mid.lat,
        lon: mid.lon,
        observed_at: new Date(upd == null ? now : upd).toISOString(),
        ingested_at: ingestedAt,
      });
    } catch (_) { /* skip */ }
  }
  return out;
}

// `last` maps id -> { feed, source, impact }. `events` are the active events of the feeds that answered;
// `answered` is the set of feed names that answered. An event is cleared only when its own feed answered.
function diffEvents(events, answered, last, ingestedAt) {
  const messages = [];
  const now = new Set();
  for (const e of events) {
    now.add(e.id);
    const prev = last.get(e.id);
    if (prev && prev.impact === e.impact) continue;
    last.set(e.id, { feed: e.feed, source: e.source, impact: e.impact });
    messages.push(e);
  }
  for (const [id, prev] of [...last]) {
    if (now.has(id) || !answered.has(prev.feed)) continue;
    last.delete(id);
    messages.push({ source: prev.source, id, feed: prev.feed, status: 'cleared', ingested_at: ingestedAt });
  }
  return messages;
}

module.exports = { DEFAULT_FEED_LIST, DEFAULT_OPEN511_LIST, parseFeedList, midpoint, isInterstate, parseWzdx, parseOpen511, open511Impact, diffEvents };
