// Orchestrates one disruption trigger into the "unified comparative recovery payload" (spec Section 4,
// Transform row): both horizons solved, each independently feasibility-checked, with the KPIs the
// dashboard needs (spec Section 5, Phase 4 item 3).

"use strict";

const S = require("./schedule");
const { solveRecovery } = require("./model");
const { checkFeasibility } = require("./feasibility");

function groupFor(disruptions) {
  const ids = new Set();
  for (const d of disruptions) {
    const f = S.flightById(d.flightId);
    if (!f) throw new Error(`Unknown flight: ${d.flightId}`);
    ids.add(f.aircraft);
    for (const p of S.swapPartners(f.aircraft)) ids.add(p);
  }
  return [...ids];
}

function summarize(result, feasibility) {
  const totalDelayMin = Object.values(result.delays).reduce((a, b) => a + b, 0);
  const swaps = result.pool.filter((fid) => {
    const base = S.flightById(fid);
    return result.assignments[fid] && result.assignments[fid] !== base.aircraft;
  }).length;
  return {
    horizon: result.horizon,
    solverStatus: result.status,
    objectiveCost: result.objective,
    totalDelayMin,
    swaps,
    cancellations: result.cancellations.length,
    cancelledFlights: result.cancellations,
    feasible: feasibility.feasible,
    violations: feasibility.violations,
    day2CascadeDelays: feasibility.day2CascadeDelays,
    assignments: result.assignments,
    delays: result.delays,
    pool: result.pool,
  };
}

// disruptions: [{flightId, groundHours}]
function runComparison(disruptions) {
  const group = groupFor(disruptions);
  const myopic = solveRecovery(disruptions, "myopic");
  const rolling = solveRecovery(disruptions, "rolling");
  const myopicCheck = checkFeasibility(myopic, group);
  const rollingCheck = checkFeasibility(rolling, group);

  return {
    disruptions,
    group,
    decidedAt: new Date().toISOString(),
    myopic: summarize(myopic, myopicCheck),
    rolling: summarize(rolling, rollingCheck),
  };
}

module.exports = { runComparison, groupFor };
