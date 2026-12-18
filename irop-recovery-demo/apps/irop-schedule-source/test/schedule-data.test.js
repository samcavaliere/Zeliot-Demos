"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const path = require("path");

test("schedule.json has the baseline network", () => {
  const data = JSON.parse(fs.readFileSync(path.join(__dirname, "..", "schedule.json"), "utf8"));
  assert.equal(data.flights.length, 29);
  assert.equal(data.aircraft.length, 5);
  assert.equal(data.airports.length, 4);
  for (const id of ["F202", "F401", "F503"]) {
    assert.ok(data.flights.some((f) => f.id === id), `missing ${id}`);
  }
});
