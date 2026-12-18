const test = require("node:test");
const assert = require("node:assert");
const http = require("http");
const { startServer, USER_AGENT } = require("../http");
const { kafkaConfig, logEnvRead, createProducer } = require("../kafka");
const corridors = require("../corridors");

const get = (port, p) => new Promise((resolve, reject) => {
  http.get({ port, path: p, host: "127.0.0.1", agent: false, headers: { Connection: "close" } }, (r) => {
    let b = ""; r.on("data", (d) => (b += d)); r.on("end", () => resolve({ status: r.statusCode, body: b, headers: r.headers }));
  }).on("error", reject);
});

test("health server returns ok and merges extras", async () => {
  const s = startServer({ port: 0, health: () => ({ n: 1 }) });
  await new Promise((r) => s.once("listening", r));
  const port = s.address().port;
  const r = await get(port, "/health?x=1");
  assert.strictEqual(r.status, 200);
  assert.deepStrictEqual(JSON.parse(r.body), { ok: true, n: 1 });
  assert.strictEqual(r.headers["access-control-allow-origin"], "*");
  assert.strictEqual((await get(port, "/nope")).status, 404);
  s.closeAllConnections();
  s.close();
});

test("custom routes can handle requests and errors do not crash", async () => {
  const s = startServer({ port: 0, routes: async (req, res) => { if (req.url === "/boom") throw new Error("x"); if (req.url === "/feed") { res.end("hi"); return true; } return false; } });
  await new Promise((r) => s.once("listening", r));
  const port = s.address().port;
  assert.strictEqual((await get(port, "/feed")).body, "hi");
  assert.strictEqual((await get(port, "/boom")).status, 500);
  assert.strictEqual((await get(port, "/health")).status, 200);
  s.closeAllConnections();
  s.close();
});

test("kafkaConfig reads names and aliases, logs names only", () => {
  const keep = { ...process.env };
  process.env.KAFKA_BOOTSTRAP_SERVER_URL = "b1:9092, b2:9092";
  process.env.KAFKA_SASL_USERNAME = "u";
  process.env.KAFKA_SASL_PASSWORD = "SECRET-VALUE";
  process.env.KAFKA_SSL = "true";
  const cfg = kafkaConfig("t");
  assert.deepStrictEqual(cfg.brokers, ["b1:9092", "b2:9092"]);
  assert.strictEqual(cfg.sasl.mechanism, "scram-sha-512");
  assert.strictEqual(cfg.ssl, true);
  const lines = [];
  const orig = console.log; console.log = (...a) => lines.push(a.join(" "));
  logEnvRead();
  console.log = orig;
  const out = lines.join("\n");
  assert.match(out, /KAFKA_SASL_PASSWORD/);
  assert.ok(!out.includes("SECRET-VALUE"));
  for (const k of Object.keys(process.env)) if (!(k in keep)) delete process.env[k];
});

test("DRY_RUN producer prints and never needs kafkajs", async () => {
  process.env.DRY_RUN = "true";
  const p = createProducer("t");
  const lines = [];
  const orig = console.log; console.log = (...a) => lines.push(a.join(" "));
  await p.connect();
  await p.send("tr.test", [{ key: "k", value: { a: 1 } }]);
  console.log = orig;
  assert.ok(lines.some((l) => l.includes("tr.test") && l.includes('{"a":1}')));
  delete process.env.DRY_RUN;
});

test("corridors fall back to the local file when the URL fails", async () => {
  corridors.resetCache();
  process.env.CORRIDORS_URL = "http://127.0.0.1:1/corridors.json";
  const d = await corridors.loadCorridors({ force: true });
  assert.strictEqual(d.corridors.length, 15);
  delete process.env.CORRIDORS_URL;
  corridors.resetCache();
});

test("user agent is the demo name", () => assert.strictEqual(USER_AGENT, "condense-transport-radar-demo"));
