// The independent feasibility checker (spec Section 2 and Section 5 Phase 2 item 3).
//
// This module never looks at model.js's internal constraints. It takes a solved recovery result,
// rebuilds the actual flight-by-flight state it implies (including, for a Myopic result, Day 2 flights
// that the Myopic model never touched and so keep their baseline assignment), and rechecks every flight
// from scratch against the four hard rules: aircraft type matching, the 45 minute minimum turn, airport
// continuity, and overnight maintenance completion. A plan is only shown to the user after this check.

"use strict";

const S = require("./schedule");

// Build the effective post-recovery state: every flight in the group's aircraft, with the recovered
// aircraft/delay for flights the model touched (result.pool) and the untouched baseline otherwise.
function effectiveState(result, groupAircraftIds) {
  const touched = new Map(); // flightId -> { aircraft, dep }
  for (const fid of result.pool) {
    const aircraft = result.assignments[fid];
    if (aircraft === null) continue; // cancelled
    const base = S.flightById(fid);
    touched.set(fid, { aircraft, dep: base.dep + (result.delays[fid] || 0) });
  }

  const byAircraft = {};
  for (const acId of groupAircraftIds) byAircraft[acId] = [];

  for (const acId of groupAircraftIds) {
    for (const f of S.flightsByAircraft(acId)) {
      if (result.cancellations.includes(f.id)) continue; // cancelled, not flown by anyone
      if (touched.has(f.id)) continue; // this flight moved to someone else, handled below
      byAircraft[acId].push({ ...f, dep: f.dep, arr: f.dep + S.BLOCK_MIN, actualAircraft: acId });
    }
  }
  for (const [fid, { aircraft, dep }] of touched.entries()) {
    const base = S.flightById(fid);
    byAircraft[aircraft].push({ ...base, dep, arr: dep + S.BLOCK_MIN, actualAircraft: aircraft });
  }

  for (const acId of groupAircraftIds) byAircraft[acId].sort((a, b) => a.dep - b.dep);
  return byAircraft;
}

function checkFeasibility(result, groupAircraftIds) {
  const byAircraft = effectiveState(result, groupAircraftIds);
  const violations = [];
  const day2CascadeDelays = {}; // flightId -> extra minutes needed to restore feasibility

  for (const acId of groupAircraftIds) {
    const ac = S.aircraftById(acId);
    const flights = byAircraft[acId];

    for (const f of flights) {
      if (f.type !== ac.type) {
        violations.push({ kind: "type_mismatch", aircraft: acId, flight: f.id });
      }
    }

    for (let i = 1; i < flights.length; i++) {
      const prev = flights[i - 1];
      const cur = flights[i];
      if (prev.day === cur.day) {
        if (prev.to !== cur.from) {
          violations.push({
            kind: "continuity",
            aircraft: acId,
            from: prev.id,
            to: cur.id,
            detail: `${acId} lands ${prev.to} on ${prev.id} but ${cur.id} departs ${cur.from}`,
          });
        } else if (cur.dep - prev.arr < S.MIN_TURN_MIN) {
          violations.push({
            kind: "turn_time",
            aircraft: acId,
            from: prev.id,
            to: cur.id,
            shortfallMin: S.MIN_TURN_MIN - (cur.dep - prev.arr),
          });
        }
      } else if (prev.day === 1 && cur.day === 2) {
        if (prev.to !== cur.from) {
          violations.push({
            kind: "continuity",
            aircraft: acId,
            from: prev.id,
            to: cur.id,
            detail: `${acId} lands ${prev.to} on ${prev.id} but ${cur.id} departs ${cur.from}`,
          });
        } else if (prev.to !== ac.maintCity) {
          // Maintenance is a property of this tail: it can only happen at its designated city,
          // whatever flight number is nominally attached to it the next morning.
          violations.push({
            kind: "overnight_wrong_city",
            aircraft: acId,
            lastFlight: prev.id,
            endsAt: prev.to,
            maintCity: ac.maintCity,
            nextFlight: cur.id,
            detail: `${acId} ends Day 1 at ${prev.to}, not its maintenance city ${ac.maintCity}; ` +
              `it cannot complete maintenance there before ${cur.id} on Day 2`,
          });
        } else {
          const completion = S.maintenanceCompletion(prev.arr);
          if (cur.dep < completion) {
            const shortfall = completion - cur.dep;
            day2CascadeDelays[cur.id] = shortfall;
            violations.push({
              kind: "maintenance_not_complete",
              aircraft: acId,
              lastFlight: prev.id,
              nextFlight: cur.id,
              maintenanceCompletesAt: completion,
              scheduledDeparture: cur.dep,
              cascadeDelayMin: shortfall,
            });
          }
        }
      }
    }
  }

  return {
    feasible: violations.length === 0,
    violations,
    day2CascadeDelays,
  };
}

module.exports = { checkFeasibility, effectiveState };
