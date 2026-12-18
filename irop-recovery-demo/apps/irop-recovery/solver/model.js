// The dual-horizon mixed-integer recovery model.
//
// Implementation note (documented, not hidden): the source instructions specify Python + IBM DOcplex
// + CPLEX. That is a commercial, licensed solver this build cannot install without the user's license.
// This model solves the same mixed-integer program with the open source solver javascript-lp-solver
// (branch and bound over a linear relaxation), which is exact for a problem this size. Swap in
// DOcplex/CPLEX later by replacing this file's solve() call; the variables and constraints below are
// the model, independent of which solver executes them.
//
// Variables per candidate flight f and candidate aircraft a of the same type:
//   x[f,a]   binary, 1 if flight f is operated by aircraft a
//   cancel_f binary, 1 if flight f is cancelled
//   delay_f  continuous >= 0, minutes f's departure is pushed back (never earlier)
// One flight is assigned to exactly one aircraft, or cancelled.
// Candidate aircraft are chronologically chained: for each aircraft, every pair of candidate flights
// that are adjacent in original schedule order gets a hard continuity rule (same aircraft implies the
// next flight's origin is the previous flight's destination) and a timing rule (45 minute minimum turn
// within a day, or full maintenance completion across the Day 1 / Day 2 boundary).
//
// Myopic horizon: candidate pool is Day 1 flights only. No Day 1/Day 2 boundary constraint exists,
// so the model cannot see, and does not pay for, an aircraft ending the night in the wrong city or
// missing its maintenance window. That blindness is the point: it matches what a single-day planner
// actually does, and it is exactly what the independent feasibility checker (feasibility.js) catches
// afterward.
// Rolling horizon: candidate pool is Day 1 and Day 2 flights together, with the boundary rule enforced
// inside the model, so the optimizer pays the true two-day cost of any choice up front.

"use strict";

const solver = require("javascript-lp-solver");
const S = require("./schedule");

const DELAY_COST_PER_MIN = 50;
const REASSIGN_FEE = 1500;
const CANCEL_COST = 50000;
const BIG_M = 100000;

function buildCandidatePool(disruptions, horizon) {
  const pool = []; // flights in play
  const aircraftIds = new Set();
  const groundedRelease = {}; // aircraftId -> release time (minutes)
  const cutoffByAircraft = {}; // aircraftId -> the disruption time that opened its candidate window
  const seenFlightIds = new Set();

  for (const d of disruptions) {
    const disrupted = S.flightById(d.flightId);
    const release = disrupted.arr + d.groundHours * 60;
    groundedRelease[disrupted.aircraft] = release;

    const group = [disrupted.aircraft, ...S.swapPartners(disrupted.aircraft)];
    for (const acId of group) {
      aircraftIds.add(acId);
      cutoffByAircraft[acId] = disrupted.arr;
      for (const f of S.flightsByAircraft(acId)) {
        if (f.dep < disrupted.arr) continue; // already flown, not a decision
        if (f.day === 2 && horizon === "myopic") continue; // myopic cannot see Day 2
        if (seenFlightIds.has(f.id)) continue;
        seenFlightIds.add(f.id);
        pool.push(f);
      }
    }
  }
  pool.sort((a, b) => a.dep - b.dep);

  // Each candidate aircraft's anchor: the last flight it actually flew before its cutoff, i.e. where
  // it really is and when it is really free, the moment the pool's decisions begin. A partner aircraft
  // can only pick up a pool flight that departs from its anchor's city (or is linked to it through an
  // intermediate pool flight it also takes on); if its anchor leaves it somewhere else entirely, it
  // simply cannot be first in line for anything in this pool, which is exactly "no room to absorb it."
  const anchorByAircraft = {};
  for (const acId of aircraftIds) {
    const already = S.flightsByAircraft(acId).filter((f) => f.dep < cutoffByAircraft[acId]);
    anchorByAircraft[acId] = already.length ? already[already.length - 1] : null;
  }

  return { pool, aircraftIds: [...aircraftIds], groundedRelease, anchorByAircraft };
}

function solveRecovery(disruptions, horizon) {
  const { pool, aircraftIds, groundedRelease, anchorByAircraft } = buildCandidatePool(disruptions, horizon);
  const model = {
    optimize: "cost",
    opType: "min",
    constraints: {},
    variables: {},
    binaries: {},
  };

  const addConstraintTerm = (consName, varName, coeff) => {
    model.variables[varName] = model.variables[varName] || {};
    model.variables[varName][consName] = coeff;
  };
  const setConstraintBound = (consName, bound) => {
    model.constraints[consName] = Object.assign(model.constraints[consName] || {}, bound);
  };

  // x[f,a] and cancel_f, plus the "assign exactly one" constraint per flight.
  for (const f of pool) {
    const assignCons = `assign_${f.id}`;
    setConstraintBound(assignCons, { equal: 1 });
    const cancelVar = `cancel_${f.id}`;
    model.binaries[cancelVar] = 1;
    addConstraintTerm(assignCons, cancelVar, 1);
    addConstraintTerm("cost", cancelVar, 1);
    model.variables[cancelVar].cost = CANCEL_COST;

    const delayVar = `delay_${f.id}`;
    model.variables[delayVar] = model.variables[delayVar] || {};
    model.variables[delayVar].cost = DELAY_COST_PER_MIN;

    for (const acId of aircraftIds) {
      const ac = S.aircraftById(acId);
      if (ac.type !== f.type) continue;
      const xVar = `x_${f.id}_${acId}`;
      model.binaries[xVar] = 1;
      addConstraintTerm(assignCons, xVar, 1);
      model.variables[xVar].cost = acId === f.aircraft ? 0 : REASSIGN_FEE;
    }
  }

  // Ordering and continuity across every pair of same-type pool flights (f before g), checked for
  // every candidate aircraft. Two notes on why "every pair," not just time-adjacent ones:
  //
  // 1. Continuity needs to know whether f and g would be truly back to back on aircraft a, i.e.
  //    whether some other candidate flight h (f.dep < h.dep < g.dep) also ends up on a and breaks
  //    them apart. That is exactly what the "minus the intermediates" term below tests: if no
  //    intermediate is chosen, f and g are adjacent and must satisfy f.to == g.from; if one is
  //    chosen, f and g are not really adjacent and this pair imposes nothing (h's own pairs with f
  //    and g carry the real constraint).
  // 2. Timing (turn time or maintenance) does not need that same gating: if f, h, g are genuinely
  //    consecutive on one aircraft with valid turns at each step, the direct f-to-g timing bound is
  //    already implied by chaining through h, so asserting it directly is redundant, never wrong.
  //    Applying it to every pair, not just adjacent ones, costs nothing but catches the case this
  //    model would otherwise miss: two flights that originally belonged to different aircraft and
  //    merely tie or interleave in time, which have no "chain" relationship to fall back on.
  const sameType = (t) => pool.filter((f) => f.type === t);
  const typesInPlay = [...new Set(pool.map((f) => f.type))];

  for (const t of typesInPlay) {
    const flights = sameType(t).sort((a, b) => a.dep - b.dep);
    for (let i = 0; i < flights.length; i++) {
      for (let j = i + 1; j < flights.length; j++) {
        const f = flights[i];
        const g = flights[j];
        if (f.id === g.id) continue;
        const intermediates = flights.filter((h) => h.dep > f.dep && h.dep < g.dep);

        for (const acId of aircraftIds) {
          const ac = S.aircraftById(acId);
          if (ac.type !== t) continue;
          const xfa = `x_${f.id}_${acId}`;
          const xga = `x_${g.id}_${acId}`;
          if (!model.variables[xfa] || !model.variables[xga]) continue;

          if (f.dep === g.dep) {
            // Exactly simultaneous: no intermediate can ever separate them. One aircraft, one flight.
            const cons = `simul_${acId}_${f.id}_${g.id}`;
            setConstraintBound(cons, { max: 1 });
            addConstraintTerm(cons, xfa, 1);
            addConstraintTerm(cons, xga, 1);
            continue;
          }

          // Within a day, continuity is just "lands where the next one departs." Crossing midnight,
          // the aircraft also has to be the one physically sitting at ITS OWN designated maintenance
          // city: maintenance is a property of the tail, not of whichever flight number ends up
          // attached to it, so an aircraft stranded overnight at the wrong city cannot borrow another
          // day 2 flight to paper over that (both must hold: f.to === g.from, and f.to === ac.maintCity).
          const crossesMidnight = f.day === 1 && g.day === 2;
          const continuityOk = crossesMidnight
            ? f.to === g.from && f.to === ac.maintCity
            : f.to === g.from;

          if (!continuityOk) {
            const cons = `cont_${acId}_${f.id}_${g.id}`;
            setConstraintBound(cons, { max: 1 });
            addConstraintTerm(cons, xfa, 1);
            addConstraintTerm(cons, xga, 1);
            for (const h of intermediates) {
              const xha = `x_${h.id}_${acId}`;
              if (model.variables[xha]) addConstraintTerm(cons, xha, -1);
            }
            continue;
          }

          const delayF = `delay_${f.id}`;
          const delayG = `delay_${g.id}`;

          if (f.day === g.day) {
            const cons = `turn_${acId}_${f.id}_${g.id}`;
            const rhs = S.MIN_TURN_MIN + S.BLOCK_MIN - (g.dep - f.dep) - 2 * BIG_M;
            setConstraintBound(cons, { min: rhs });
            addConstraintTerm(cons, delayG, 1);
            addConstraintTerm(cons, delayF, -1);
            addConstraintTerm(cons, xfa, -BIG_M);
            addConstraintTerm(cons, xga, -BIG_M);
          } else if (f.day === 1 && g.day === 2 && horizon === "rolling") {
            // Overnight maintenance: dep[g] >= max(arr[f], MAINT_EARLIEST) + MAINT_DURATION_MIN,
            // linearized as two lower bounds on dep[g], both active only when both assigned to acId.
            const boundA = S.MAINT_EARLIEST + S.MAINT_DURATION_MIN;
            const boundB = S.BLOCK_MIN + S.MAINT_DURATION_MIN;

            const consA = `maintA_${acId}_${f.id}_${g.id}`;
            setConstraintBound(consA, { min: boundA - g.dep - 2 * BIG_M });
            addConstraintTerm(consA, delayG, 1);
            addConstraintTerm(consA, xfa, -BIG_M);
            addConstraintTerm(consA, xga, -BIG_M);

            const consB = `maintB_${acId}_${f.id}_${g.id}`;
            setConstraintBound(consB, { min: boundB - (g.dep - f.dep) - 2 * BIG_M });
            addConstraintTerm(consB, delayG, 1);
            addConstraintTerm(consB, delayF, -1);
            addConstraintTerm(consB, xfa, -BIG_M);
            addConstraintTerm(consB, xga, -BIG_M);
          }
        }
      }
    }
  }

  // Grounding release: the disrupted aircraft cannot fly any pool flight before it is released,
  // whether that flight was originally its own or it picks one up from a swap partner.
  for (const [acId, release] of Object.entries(groundedRelease)) {
    for (const f of pool) {
      const xVar = `x_${f.id}_${acId}`;
      if (!model.variables[xVar]) continue;
      const delayVar = `delay_${f.id}`;
      const cons = `ground_${acId}_${f.id}`;
      setConstraintBound(cons, { min: release - f.dep - BIG_M });
      addConstraintTerm(cons, delayVar, 1);
      addConstraintTerm(cons, xVar, -BIG_M);
    }
  }

  // Anchor each candidate aircraft to where it actually is and when it is actually free: its first
  // pool flight must depart from its anchor's city, no earlier than anchor.arr + 45, unless some other
  // pool flight it also takes on sits in between and becomes the real link instead (same intermediate
  // gating as the pairwise rule above). Without this, nothing stops the model from handing a flight to
  // an aircraft that is nowhere near it, which is exactly the bug a from-scratch review would catch.
  for (const acId of aircraftIds) {
    const anchor = anchorByAircraft[acId];
    if (!anchor) continue; // no flight at all before this aircraft's cutoff; nothing to anchor to
    const ac = S.aircraftById(acId);
    for (const g of pool) {
      if (g.type !== ac.type) continue;
      if (g.dep <= anchor.dep) continue; // only flights genuinely after the anchor
      const xga = `x_${g.id}_${acId}`;
      if (!model.variables[xga]) continue;
      const intermediates = pool.filter(
        (h) => h.type === ac.type && h.dep > anchor.dep && h.dep < g.dep
      );

      if (anchor.to !== g.from) {
        const cons = `anchorCont_${acId}_${g.id}`;
        setConstraintBound(cons, { max: 0 });
        addConstraintTerm(cons, xga, 1);
        for (const h of intermediates) {
          const xha = `x_${h.id}_${acId}`;
          if (model.variables[xha]) addConstraintTerm(cons, xha, -1);
        }
        continue;
      }

      const cons = `anchorTurn_${acId}_${g.id}`;
      const rhs = S.MIN_TURN_MIN - (g.dep - anchor.arr) - BIG_M;
      setConstraintBound(cons, { min: rhs });
      addConstraintTerm(cons, `delay_${g.id}`, 1);
      addConstraintTerm(cons, xga, -BIG_M);
    }
  }

  const solved = solver.Solve(model);

  const assignments = {};
  const delays = {};
  const cancellations = [];
  for (const f of pool) {
    delays[f.id] = Math.round((solved[`delay_${f.id}`] || 0) * 100) / 100;
    if (solved[`cancel_${f.id}`] === 1) {
      cancellations.push(f.id);
      assignments[f.id] = null;
    } else {
      for (const acId of aircraftIds) {
        if (solved[`x_${f.id}_${acId}`] === 1) assignments[f.id] = acId;
      }
    }
  }

  return {
    horizon,
    status: solved.feasible ? "integer optimal" : "infeasible",
    objective: Math.round((solved.result || 0) * 100) / 100,
    pool: pool.map((f) => f.id),
    assignments,
    delays,
    cancellations,
  };
}

module.exports = { solveRecovery, DELAY_COST_PER_MIN, REASSIGN_FEE, CANCEL_COST };
