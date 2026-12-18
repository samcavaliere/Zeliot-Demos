// Geometry shared by the connectors and the transform.
// The inside-corridor test is the same as page/score.py (equirectangular approximation).

function xy(lon, lat, lat0) {
  return [lon * 111.32 * Math.cos((lat0 * Math.PI) / 180), lat * 110.57];
}

function distToSegment(p, a, b) {
  const dx = b[0] - a[0];
  const dy = b[1] - a[1];
  const len2 = dx * dx + dy * dy;
  const t = len2 ? Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / len2)) : 0;
  return Math.hypot(a[0] + t * dx - p[0], a[1] + t * dy - p[1]);
}

// Ray casting. poly is [[lon, lat], ...].
function pointInPolygon(x, y, poly) {
  let c = false;
  let j = poly.length - 1;
  for (let i = 0; i < poly.length; i++) {
    const [xi, yi] = poly[i];
    const [xj, yj] = poly[j];
    if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) c = !c;
    j = i;
  }
  return c;
}

// True when the point is within buffer_km of the corridor centerline.
// A one-point centerline is a circle (chi-hub). tx-triangle also counts its interior.
function inside(corridor, lon, lat) {
  if (typeof lon !== "number" || typeof lat !== "number" || Number.isNaN(lon) || Number.isNaN(lat)) return false;
  const cl = corridor.centerline;
  const P = xy(lon, lat, lat);
  if (cl.length === 1) {
    const A = xy(cl[0][0], cl[0][1], lat);
    return Math.hypot(P[0] - A[0], P[1] - A[1]) <= corridor.buffer_km;
  }
  for (let i = 0; i < cl.length - 1; i++) {
    const a = xy(cl[i][0], cl[i][1], lat);
    const b = xy(cl[i + 1][0], cl[i + 1][1], lat);
    if (distToSegment(P, a, b) <= corridor.buffer_km) return true;
  }
  return corridor.id === "tx-triangle" && pointInPolygon(lon, lat, cl);
}

// Name of the first corridor containing the point, or null.
function corridorOf(corridors, lon, lat) {
  for (const c of corridors) if (inside(c, lon, lat)) return c.name;
  return null;
}

// An alert polygon touches a corridor when a polygon point is inside the corridor,
// or a centerline point is inside the polygon.
function polygonTouchesCorridor(corridor, polygon) {
  if (!Array.isArray(polygon) || polygon.length < 3) return false;
  return (
    polygon.some(([x, y]) => inside(corridor, x, y)) ||
    corridor.centerline.some(([x, y]) => pointInPolygon(x, y, polygon))
  );
}

// Great-circle distance in km.
function haversineKm(lat1, lon1, lat2, lon2) {
  const R = 6371.0088;
  const rad = (d) => (d * Math.PI) / 180;
  const dLat = rad(lat2 - lat1);
  const dLon = rad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(rad(lat1)) * Math.cos(rad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}

module.exports = { xy, distToSegment, pointInPolygon, inside, corridorOf, polygonTouchesCorridor, haversineKm };
