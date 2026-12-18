"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const S = require("../schedule");

test("baseline network has 5 aircraft, 29 flights, 4 airports", () => {
  assert.equal(S.AIRCRAFT.length, 5);
  assert.equal(S.FLIGHTS.length, 29);
  assert.equal(S.AIRPORTS.length, 4);
});

test("every named entity the benchmark scenarios need is present", () => {
  for (const id of ["F202", "F203", "F204", "F303", "F311", "F312", "F401", "F503"]) {
    assert.ok(S.flightById(id), `missing flight ${id}`);
  }
  for (const id of ["A2", "A3", "B1", "B2"]) {
    assert.ok(S.aircraftById(id), `missing aircraft ${id}`);
  }
  assert.ok(S.AIRPORTS.includes("WPG"), "Winnipeg missing");
  assert.ok(S.AIRPORTS.includes("YYC"), "Calgary missing");
});

test("undisrupted baseline is 100% feasible under all four hard rules", () => {
  for (const ac of S.AIRCRAFT) {
    const day1 = S.flightsByAircraft(ac.id).filter((f) => f.day === 1);
    const day2 = S.flightsByAircraft(ac.id).filter((f) => f.day === 2);
    for (const f of [...day1, ...day2]) assert.equal(f.type, ac.type, `${f.id} type mismatch`);

    for (let i = 1; i < day1.length; i++) {
      assert.equal(day1[i].from, day1[i - 1].to, `${ac.id} day1 continuity at ${day1[i].id}`);
      assert.ok(
        day1[i].dep - day1[i - 1].arr >= S.MIN_TURN_MIN,
        `${ac.id} day1 turn time at ${day1[i].id}`
      );
    }
    for (let i = 1; i < day2.length; i++) {
      assert.equal(day2[i].from, day2[i - 1].to, `${ac.id} day2 continuity at ${day2[i].id}`);
      assert.ok(
        day2[i].dep - day2[i - 1].arr >= S.MIN_TURN_MIN,
        `${ac.id} day2 turn time at ${day2[i].id}`
      );
    }

    const lastDay1 = day1[day1.length - 1];
    assert.equal(lastDay1.to, ac.maintCity, `${ac.id} should end Day 1 at its maintenance city`);
    if (day2.length) {
      assert.equal(day2[0].from, ac.maintCity, `${ac.id} should start Day 2 at its maintenance city`);
      const completion = S.maintenanceCompletion(lastDay1.arr);
      assert.ok(
        day2[0].dep >= completion,
        `${ac.id} Day 2 departs before maintenance completes (baseline)`
      );
    }
  }
});
