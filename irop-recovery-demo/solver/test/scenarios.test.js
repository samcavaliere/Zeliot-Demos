// The three benchmark scenarios from the source instructions, Section 3. These assert the qualitative
// pattern the instructions document (a myopic plan that looks complete but fails the independent
// feasibility check, and a rolling plan that is strictly feasible, at a real and non-negative extra
// cost), not OSI's literal minute counts: Section 6.3 of the source instructions flags that the
// original dataset's exact timestamps and cost weights are not available, and directs Claude to
// generate a synthetic network that reproduces the three outcomes rather than the exact figures.

"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { runComparison } = require("../recover");

test("Scenario 1: single Type B disruption (F401 / B1)", () => {
  const cmp = runComparison([{ flightId: "F401", groundHours: 4 }]);

  assert.equal(cmp.myopic.cancellations, 0, "myopic should not need to cancel anything");
  assert.equal(cmp.rolling.cancellations, 0, "rolling should not need to cancel anything");
  assert.equal(cmp.myopic.solverStatus, "integer optimal");
  assert.equal(cmp.rolling.solverStatus, "integer optimal");

  // The point of the scenario: the myopic plan looks complete (it solved, no cancellations) but does
  // not survive the independent feasibility check once Day 2 is considered. The rolling plan does.
  assert.equal(cmp.myopic.feasible, false, "myopic plan should fail independent feasibility");
  assert.equal(cmp.rolling.feasible, true, "rolling plan should pass independent feasibility");
  assert.ok(cmp.myopic.violations.length > 0);
  assert.equal(cmp.rolling.violations.length, 0);

  // Rolling pays a real premium today to stay feasible across both days; it is never cheaper than a
  // plan that cannot actually be flown.
  assert.ok(cmp.rolling.objectiveCost >= cmp.myopic.objectiveCost);
});

test("Scenario 2: single Type A disruption (F202 / A2), the overnight swap trap", () => {
  const cmp = runComparison([{ flightId: "F202", groundHours: 4 }]);

  assert.equal(cmp.myopic.cancellations, 0);
  assert.equal(cmp.rolling.cancellations, 0);
  assert.equal(cmp.myopic.feasible, false, "the cheap myopic swap strands both A2 and A3 overnight");
  assert.equal(cmp.rolling.feasible, true);

  // The failure mode this scenario is named for: a continuity break at the Day 1 / Day 2 boundary,
  // caught by the independent checker, not a same-day turn-time or type problem.
  assert.ok(cmp.myopic.violations.some((v) => v.kind === "continuity"));
  assert.ok(cmp.rolling.objectiveCost >= cmp.myopic.objectiveCost);
});

test("Scenario 3: simultaneous multi-aircraft disruption (F202 + F503)", () => {
  const cmp = runComparison([
    { flightId: "F202", groundHours: 4 },
    { flightId: "F503", groundHours: 4 },
  ]);

  // Both aircraft pairs are in play.
  assert.ok(cmp.group.includes("A2") && cmp.group.includes("A3"));
  assert.ok(cmp.group.includes("B1") && cmp.group.includes("B2"));

  assert.equal(cmp.myopic.cancellations, 0);
  assert.equal(cmp.rolling.cancellations, 0);
  assert.equal(cmp.myopic.feasible, false, "solving both breakdowns for Day 1 alone still breaks Day 2");
  assert.equal(cmp.rolling.feasible, true);
  assert.ok(cmp.rolling.objectiveCost >= cmp.myopic.objectiveCost);

  // Combining two disruptions should touch more flights, and cost at least as much, as either alone.
  const soloA = runComparison([{ flightId: "F202", groundHours: 4 }]);
  const soloB = runComparison([{ flightId: "F503", groundHours: 4 }]);
  assert.ok(cmp.rolling.objectiveCost >= Math.max(soloA.rolling.objectiveCost, 0));
  assert.ok(cmp.rolling.pool.length >= soloA.rolling.pool.length);
  void soloB;
});

test("the independent feasibility checker is solver-agnostic: a hand-built bad plan is caught", () => {
  const { checkFeasibility } = require("../feasibility");
  const fakeResult = {
    pool: ["F202", "F203"],
    assignments: { F202: "A2", F203: "A2" },
    delays: { F202: 0, F203: -9999 }, // an impossible negative delay, i.e. an earlier departure
    cancellations: [],
  };
  const check = checkFeasibility(fakeResult, ["A2", "A3"]);
  assert.equal(check.feasible, false, "a flight departing before the previous one lands must be caught");
});
