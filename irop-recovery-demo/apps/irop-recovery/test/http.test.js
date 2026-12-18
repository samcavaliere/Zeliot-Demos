"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const path = require("node:path");

function waitForPort(port, tries = 40) {
  return new Promise((resolve, reject) => {
    const attempt = (n) => {
      fetch(`http://127.0.0.1:${port}/health`)
        .then(() => resolve())
        .catch(() => {
          if (n <= 0) return reject(new Error("server did not start"));
          setTimeout(() => attempt(n - 1), 100);
        });
    };
    attempt(tries);
  });
}

test("transform serves schedule, dashboard, and solves a disruption over HTTP with no Kafka", async (t) => {
  const port = 8137;
  const child = spawn(process.execPath, [path.join(__dirname, "..", "index.js")], {
    env: { ...process.env, DRY_RUN: "true", HTTP_PORT: String(port) },
    stdio: "pipe",
  });
  t.after(() => child.kill());
  await waitForPort(port);

  const health = await (await fetch(`http://127.0.0.1:${port}/health`)).json();
  assert.equal(health.ok, true);

  const schedule = await (await fetch(`http://127.0.0.1:${port}/schedule`)).json();
  assert.equal(schedule.flights.length, 29);

  const page = await (await fetch(`http://127.0.0.1:${port}/`)).text();
  assert.match(page, /Myopic/);
  assert.match(page, /Rolling/);

  const disruptRes = await fetch(`http://127.0.0.1:${port}/disrupt`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ disruptions: [{ flightId: "F202", groundHours: 4 }] }),
  });
  const comparison = await disruptRes.json();
  assert.equal(comparison.myopic.feasible, false);
  assert.equal(comparison.rolling.feasible, true);

  const feed = await (await fetch(`http://127.0.0.1:${port}/feed`)).json();
  assert.ok(feed.latest, "GET /feed should serve the latest comparison after a disruption");
});
