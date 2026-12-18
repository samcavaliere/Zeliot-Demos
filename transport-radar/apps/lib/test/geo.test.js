const test = require("node:test");
const assert = require("node:assert");
const path = require("path");
const geo = require("../geo");

const G = require(path.join(__dirname, "..", "..", "..", "corridors.json"));
// Expected values come from page/score.py's own inside() and polygon rules.
const expected = require("./fixtures/geo-expected.json");

test("inside() matches page/score.py on sample points", () => {
  assert.ok(expected.points.length >= 10);
  for (const p of expected.points) {
    const got = G.corridors.filter((c) => geo.inside(c, p.lon, p.lat)).map((c) => c.id);
    assert.deepStrictEqual(got, p.corridors, `point ${p.name}`);
  }
});

test("polygonTouchesCorridor() matches page/score.py rules", () => {
  for (const p of expected.polygons) {
    const got = G.corridors.filter((c) => geo.polygonTouchesCorridor(c, p.polygon)).map((c) => c.id);
    assert.deepStrictEqual(got, p.corridors, `polygon ${p.name}`);
  }
});

test("corridorOf() returns the first matching name or null", () => {
  assert.strictEqual(geo.corridorOf(G.corridors, -71.06, 42.36), "I-95 Northeast");
  assert.strictEqual(geo.corridorOf(G.corridors, -40, 30), null);
});

test("bad input is outside, not a crash", () => {
  const c = G.corridors[0];
  assert.strictEqual(geo.inside(c, undefined, 40), false);
  assert.strictEqual(geo.inside(c, NaN, NaN), false);
  assert.strictEqual(geo.polygonTouchesCorridor(c, null), false);
});

test("haversineKm", () => {
  assert.ok(Math.abs(geo.haversineKm(40.7128, -74.006, 42.3601, -71.0589) - 306) < 5); // NYC to Boston
  assert.strictEqual(geo.haversineKm(10, 10, 10, 10), 0);
});
