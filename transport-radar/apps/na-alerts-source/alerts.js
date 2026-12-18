'use strict';
// Parsing for Environment Canada (GeoJSON) and Mexico SMN (Atom index plus CAP files), polygon simplification,
// and the publish/cancel rules.

const MAX_POINTS = 40;

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);
const ms = (s) => { const t = Date.parse(s); return Number.isNaN(t) ? null : t; };

// ---- polygons: every ring here is [[lon, lat], ...] ----

function ringArea(ring) {
  let a = 0;
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) a += ring[j][0] * ring[i][1] - ring[i][0] * ring[j][1];
  return Math.abs(a / 2);
}

function perpDist(p, a, b) {
  const dx = b[0] - a[0];
  const dy = b[1] - a[1];
  const len2 = dx * dx + dy * dy;
  if (!len2) return Math.hypot(p[0] - a[0], p[1] - a[1]);
  const t = Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / len2));
  return Math.hypot(p[0] - (a[0] + t * dx), p[1] - (a[1] + t * dy));
}

// Douglas-Peucker on an open polyline, iterative so a 12,000 point ring cannot overflow the stack.
function dp(pts, tol) {
  const keep = new Uint8Array(pts.length);
  keep[0] = keep[pts.length - 1] = 1;
  const stack = [[0, pts.length - 1]];
  while (stack.length) {
    const [s, e] = stack.pop();
    let max = -1;
    let idx = -1;
    for (let i = s + 1; i < e; i++) {
      const d = perpDist(pts[i], pts[s], pts[e]);
      if (d > max) { max = d; idx = i; }
    }
    if (max > tol && idx > 0) { keep[idx] = 1; stack.push([s, idx], [idx, e]); }
  }
  return pts.filter((_, i) => keep[i]);
}

// Returns a closed ring with at most `max` points (the closing point counts), or null when it is not a polygon.
function simplifyRing(ring, max = MAX_POINTS) {
  let pts = (ring || []).filter((p) => Array.isArray(p) && isNum(p[0]) && isNum(p[1])).map((p) => [p[0], p[1]]);
  if (pts.length > 1 && pts[0][0] === pts[pts.length - 1][0] && pts[0][1] === pts[pts.length - 1][1]) pts = pts.slice(0, -1);
  if (pts.length < 3) return null;
  const open = max - 1; // room for the closing point
  if (pts.length > open) {
    // Close the ring first so the first and last points are both kept, then search for the smallest tolerance that fits.
    const closed = [...pts, pts[0]];
    let lo = 0;
    let hi = 360;
    let best = null;
    for (let i = 0; i < 40; i++) {
      const mid = (lo + hi) / 2;
      const r = dp(closed, mid);
      if (r.length - 1 <= open) { best = r; hi = mid; } else lo = mid;
    }
    pts = best ? best.slice(0, -1) : pts.filter((_, i) => i % Math.ceil(pts.length / open) === 0).slice(0, open);
    if (pts.length < 3) pts = [closed[0], closed[Math.floor(closed.length / 3)], closed[Math.floor((2 * closed.length) / 3)]];
  }
  return [...pts, pts[0]];
}

function largestRing(rings) {
  let best = null;
  let bestArea = -1;
  for (const r of rings) {
    if (!Array.isArray(r) || r.length < 3) continue;
    const a = ringArea(r);
    if (a > bestArea) { best = r; bestArea = a; }
  }
  return best;
}

function centroid(ring) {
  const pts = ring.slice(0, -1);
  return { lon: pts.reduce((s, p) => s + p[0], 0) / pts.length, lat: pts.reduce((s, p) => s + p[1], 0) / pts.length };
}

function polygonsOf(geometry) {
  if (!geometry) return [];
  if (geometry.type === 'Polygon') return [geometry.coordinates && geometry.coordinates[0]];
  if (geometry.type === 'MultiPolygon') return (geometry.coordinates || []).map((p) => p && p[0]);
  return [];
}

// ---- Environment Canada ----

// Skips alerts whose status is ended or whose event_end_datetime has passed.
function parseEc(payload, now, ingestedAt) {
  const out = [];
  const features = payload && Array.isArray(payload.features) ? payload.features : [];
  for (const f of features) {
    try {
      const p = (f && f.properties) || {};
      if (String(p.status_en || '').toLowerCase() === 'ended') continue;
      const end = ms(p.event_end_datetime);
      if (end != null && end < now) continue;
      const ring = simplifyRing(largestRing(polygonsOf(f.geometry)));
      if (!ring || f.id == null) continue;
      const c = centroid(ring);
      const pub = ms(p.publication_datetime);
      out.push({
        source: 'ec',
        id: String(f.id),
        event: p.alert_name_en || null,
        office: `Environment Canada, ${p.province || ''} ${p.feature_name_en || ''}`.replace(/\s+/g, ' ').trim(),
        polygon: ring,
        ends: p.event_end_datetime || null,
        county_fips: [],
        lat: c.lat,
        lon: c.lon,
        observed_at: new Date(pub == null ? now : pub).toISOString(),
        ingested_at: ingestedAt,
      });
    } catch (_) { /* one bad alert never stops the rest */ }
  }
  return out;
}

// ---- Mexico SMN ----

const decode = (t) => t.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
const tag = (s, name) => {
  const m = new RegExp(`<${name}(?:\\s[^>]*)?>([\\s\\S]*?)</${name}>`).exec(s);
  return m ? decode(m[1].trim()) : null;
};

// Atom index: [{ url, updated }], newest first as the feed lists them.
function parseAtom(xml) {
  const out = [];
  const re = /<entry>([\s\S]*?)<\/entry>/g;
  let m;
  while ((m = re.exec(xml || ''))) {
    const e = m[1];
    const link = /<link[^>]*type="application\/cap\+xml"[^>]*href="([^"]+)"/.exec(e) || /<link[^>]*href="([^"]+)"[^>]*type="application\/cap\+xml"/.exec(e);
    if (!link) continue;
    out.push({ url: link[1], updated: tag(e, 'updated') });
  }
  return out;
}

// SMN writes polygons as "lat,lon lat,lon ..." (latitude first). Output is [lon, lat].
function parseSmnPolygon(text) {
  const ring = [];
  for (const pair of String(text).trim().split(/\s+/)) {
    const [lat, lon] = pair.split(',').map(Number);
    if (isNum(lat) && isNum(lon) && Math.abs(lat) <= 90 && Math.abs(lon) <= 180) ring.push([lon, lat]);
  }
  return ring;
}

// One CAP file. Returns { alert, cancelled }; alert is null when it has no usable polygon or has expired.
function parseCap(xml, now, ingestedAt) {
  const identifier = tag(xml, 'identifier');
  const msgType = tag(xml, 'msgType');
  const cancelled = /^cancel$/i.test(msgType || '');
  const expires = ms(tag(xml, 'expires'));
  const rings = [];
  const re = /<polygon>([\s\S]*?)<\/polygon>/g;
  let m;
  while ((m = re.exec(xml))) rings.push(parseSmnPolygon(m[1]));
  const ring = simplifyRing(largestRing(rings));
  if (!identifier || !ring) return { alert: null, cancelled };
  const c = centroid(ring);
  const sent = ms(tag(xml, 'sent'));
  const alert = {
    source: 'smn',
    id: identifier,
    event: tag(xml, 'event'),
    office: 'SMN',
    polygon: ring,
    ends: expires == null ? null : new Date(expires).toISOString(),
    county_fips: [],
    lat: c.lat,
    lon: c.lon,
    observed_at: new Date(sent == null ? now : sent).toISOString(),
    ingested_at: ingestedAt,
  };
  return { alert, cancelled, expired: expires != null && expires < now };
}

// ---- publish and cancel ----

// `last` maps id -> the last message published for it. `active` is the list of alerts in force now.
// `answered` is the set of sources ("ec", "smn") whose list is complete this poll. An alert is cancelled once
// when its own source answered and it is no longer in force.
function diffAlerts(active, answered, last, ingestedAt) {
  const messages = [];
  const now = new Set();
  for (const a of active) {
    now.add(a.id);
    const prev = last.get(a.id);
    if (prev && prev.event === a.event && prev.ends === a.ends) continue;
    last.set(a.id, a);
    messages.push(a);
  }
  for (const [id, prev] of [...last]) {
    if (now.has(id) || !answered.has(prev.source)) continue;
    last.delete(id);
    messages.push({ ...prev, message_type: 'Cancel', ingested_at: ingestedAt });
  }
  return messages;
}

module.exports = { MAX_POINTS, ringArea, simplifyRing, largestRing, parseEc, parseAtom, parseSmnPolygon, parseCap, diffAlerts };
