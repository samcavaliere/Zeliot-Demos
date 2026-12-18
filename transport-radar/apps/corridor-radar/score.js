'use strict';
// Corridor scoring. These are the same rules as page/score.py (which scores the recorded snapshot), ported
// line for line so the two agree. If you change a weight here, change it there too and rerun the parity test.

const { inside, polygonTouchesCorridor, corridorOf } = require('./lib/geo');

const W = {
  'Blizzard Warning': 35, 'Ice Storm Warning': 35, 'Hurricane Warning': 35, 'Tornado Warning': 30,
  'Winter Storm Warning': 25, 'Tropical Storm Warning': 25, 'Lake Effect Snow Warning': 25,
  'Flash Flood Warning': 20, 'Dust Storm Warning': 20, 'Flood Warning': 15, 'High Wind Warning': 15,
  'Severe Thunderstorm Warning': 12, 'Freezing Rain Advisory': 12, 'Freezing Fog Advisory': 10,
  'Dense Fog Advisory': 10, 'Winter Weather Advisory': 10, 'Winter Storm Watch': 8,
  'Extreme Cold Warning': 8, 'Wind Advisory': 5,
};
// Environment Canada names (lower case, as the connector sends them) mapped onto the same weights
const EC_W = {
  'blizzard warning': 35, 'freezing rain warning': 35, 'snowfall warning': 25, 'snow squall warning': 25,
  'winter storm warning': 25, 'rainfall warning': 15, 'wind warning': 15, 'fog advisory': 10,
  'freezing drizzle advisory': 12, 'winter storm watch': 8, 'snow squall watch': 8, 'extreme cold warning': 8,
};
const SHORT = { 'Northeast Regional': 'NE Regional' };

// Python's round(): halves go to the even neighbour. Math.round would differ on exact ties (24.5, 0.25).
function pyRound(x, nd = 0) {
  const k = 10 ** nd;
  const t = x * k;
  const f = Math.floor(t);
  if (t - f === 0.5) return (f % 2 === 0 ? f : f + 1) / k;
  return Math.round(t) / k;
}

const cap1 = (s) => (s ? s[0].toUpperCase() + s.slice(1) : s);

function alertWeight(a) {
  if (a.source === 'ec') return EC_W[String(a.event).toLowerCase()] ?? 2;
  if (a.source === 'smn') return /lluvia/i.test(a.event) ? 15 : 10;
  return W[a.event] ?? 2;
}

// status priority matches page/score.py: closed, ground_stop, ground_delay, delay
function airportStatus(f) {
  if (!f) return 'normal';
  if (f.closed) return 'closed';
  if (f.ground_stop) return 'ground_stop';
  if (f.ground_delay_avg_min) return 'ground_delay';
  if (f.delay_max) return 'delay';
  return 'normal';
}

const levelOf = (score) => (score >= 75 ? 'Severe' : score >= 50 ? 'Disrupted' : score >= 25 ? 'Watch' : 'Normal');

// state: from state.js. G: corridors.json. now: ms. Returns everything /feed needs except the stats.
function scoreAll(state, G, now) {
  const AP = G.airports;
  const alerts = [...state.alerts.values()].filter((a) => Date.parse(a.ends) >= now);
  const trains = [...state.trains.values()];
  const roads = [...state.roads.values()];
  const corridors = [];

  for (const c of G.corridors) {
    const fips = new Set(c.county_fips);
    const drivers = [];

    // weather, cap 35: highest weight plus 25% of the rest
    const ws = [];
    const seen = new Set();
    for (const a of alerts) {
      let hit = a.county_fips.some((f) => fips.has(f));
      if (!hit && a.polygon) hit = polygonTouchesCorridor(c, a.polygon);
      if (!hit) continue;
      const event = a.source === 'ec' ? cap1(a.event) : a.event;
      const key = `${event}\u0000${a.office}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const w = alertWeight(a);
      ws.push(w);
      drivers.push({ mode: 'weather', label: `${event}, ${a.office}`, points: w });
    }
    ws.sort((x, y) => y - x);
    const weather = Math.min(35, ws.length ? ws[0] + 0.25 * ws.slice(1).reduce((s, x) => s + x, 0) : 0);

    // air, cap 30
    let air = 0;
    for (const code of c.airports) {
      const f = state.faa.get(code);
      const m = state.metar.get(code) || {};
      let pts = 0;
      const why = [];
      if (f) {
        if (f.ground_stop) { pts += 12; why.push('ground stop'); }
        if (f.ground_delay_avg_min) { pts += 8 + f.ground_delay_avg_min / 15; why.push(`ground delay program, avg ${f.ground_delay_avg_min} min`); }
        if (f.closed) { pts += 10; why.push('closed'); }
        if (f.delay_max) { pts += Math.min(6, f.delay_max / 15); why.push(`delays up to ${f.delay_max} min`); }
      }
      if (m.flight_category === 'LIFR') { pts += 4; why.push('LIFR'); }
      if (m.flight_category === 'IFR') { pts += 2; why.push('IFR'); }
      const wx = m.wx || '';
      if (/FZRA|FZDZ|\+SN|BLSN|TS/.test(wx)) { pts += 3; why.push(wx); }
      if ((m.gust_kt || 0) > 35) { pts += 2; why.push(`gusts ${m.gust_kt} kt`); }
      if (pts) {
        air += pts;
        const a = AP[code] || {};
        drivers.push({ mode: 'air', label: `${code.slice(1)}: ${why.join(', ')}`, points: pyRound(pts, 1), lat: a.lat, lon: a.lon });
      }
    }
    air = Math.min(30, air);

    // rail, cap 20
    const tin = trains.filter((t) => inside(c, t.lon, t.lat));
    let rail = 0;
    if (tin.length) {
      rail = tin.reduce((s, t) => s + t.minutes_late, 0) / tin.length / 3 + 3 * tin.filter((t) => t.minutes_late >= 60).length;
      const worst = [...tin].sort((x, y) => y.minutes_late - x.minutes_late).slice(0, 3);
      for (const t of worst) {
        if (t.minutes_late >= 30) {
          drivers.push({
            mode: 'rail',
            label: `Train ${t.train} ${SHORT[t.route] || t.route}, ${t.minutes_late} min late`,
            points: pyRound(t.minutes_late / 3 / tin.length + (t.minutes_late >= 60 ? 3 : 0), 1),
            lat: t.lat, lon: t.lon,
          });
        }
      }
    }
    rail = Math.min(20, rail);

    // highway, cap 15
    const rin = roads.filter((r) => inside(c, r.lon, r.lat));
    let hw = 0;
    for (const r of rin) hw += (r.impact === 'all-lanes-closed' ? 5 : 1.5) * (r.interstate ? 1.5 : 1);
    if (rin.length) {
      const full = rin.filter((r) => r.impact === 'all-lanes-closed').length;
      drivers.push({
        mode: 'highway',
        label: `${rin.length} active lane closures (${full} full), ${rin.filter((r) => r.interstate).length} on interstates`,
        points: pyRound(Math.min(15, hw), 1),
      });
    }
    hw = Math.min(15, hw);

    const modes = { weather: pyRound(weather, 1), air: pyRound(air, 1), rail: pyRound(rail, 1), highway: pyRound(hw, 1) };
    const compound = Object.values(modes).filter((v) => v > 0).length >= 3; // counted on the rounded values, as score.py does
    const score = pyRound(Math.min(100, weather + air + rail + hw + (compound ? 10 : 0)));
    drivers.sort((x, y) => y.points - x.points); // stable, so ties keep the order they were found
    corridors.push({ id: c.id, name: c.name, score, level: levelOf(score), compound, modes, drivers: drivers.slice(0, 5), boundary: c.boundary, airports: c.airports });
  }

  const airports = Object.entries(AP).map(([code, a]) => {
    const f = state.faa.get(code) || {};
    const m = state.metar.get(code) || {};
    return {
      id: code, name: a.name, lat: a.lat, lon: a.lon, status: airportStatus(state.faa.get(code)),
      flight_category: m.flight_category || 'VFR', delay_max: f.ground_delay_max_min || f.delay_max || null,
      delay_avg: f.ground_delay_avg_min || null, trend: f.trend || null, wx: m.wx || null, gust_kt: m.gust_kt ?? null,
      reasons: f.reasons || [], corridors: G.corridors.filter((c) => c.airports.includes(code)).map((c) => c.name),
    };
  });

  const where = (x) => corridorOf(G.corridors, x.lon, x.lat);
  const outTrains = trains.map((t) => ({ id: t.id, source: t.source, train: t.train, route: t.route, lat: t.lat, lon: t.lon, minutes_late: t.minutes_late, corridor: where(t) }));
  const outRoads = [];
  for (const r of roads) {
    const corridor = where(r);
    if (corridor) outRoads.push({ id: r.id, source: r.source, road: r.road, impact: r.impact, interstate: r.interstate, lat: r.lat, lon: r.lon, description: r.description, corridor });
  }
  const outAlerts = alerts.map((a) => ({
    source: a.source, event: a.source === 'ec' ? cap1(a.event) : a.event, county_fips: a.county_fips, polygon: a.polygon, ends: a.ends, office: a.office,
  }));
  const traffic = [...state.traffic.values()].map((t) => ({ airport: t.airport, low_aircraft: t.low_aircraft }));

  return { corridors, airports, trains: outTrains, roads: outRoads, alerts: outAlerts, traffic };
}

module.exports = { scoreAll, pyRound, airportStatus, levelOf, alertWeight };
