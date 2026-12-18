// Kafka config from environment, a producer wrapper with DRY_RUN, and env-name logging.
// Accepts the names Condense's Library connectors use plus common aliases.
const readNames = new Set();

const env = (k, d) => {
  const v = process.env[k];
  if (v !== undefined && v !== "") { readNames.add(k); return v; }
  return d;
};
const first = (keys, d) => {
  for (const k of keys) { const v = env(k); if (v !== undefined) return v; }
  return d;
};

function kafkaConfig(clientId) {
  const brokers = first(["KAFKA_BROKERS", "KAFKA_BOOTSTRAP_SERVER_URL", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER"], "localhost:9092")
    .split(",").map((s) => s.trim()).filter(Boolean);
  const cfg = { clientId: env("KAFKA_CLIENT_ID", clientId), brokers, connectionTimeout: 10000, requestTimeout: 30000 };
  const user = first(["KAFKA_USERNAME", "KAFKA_SASL_USERNAME"]);
  const pass = first(["KAFKA_PASSWORD", "KAFKA_SASL_PASSWORD"]);
  if (user && pass) {
    cfg.sasl = { mechanism: first(["KAFKA_SASL_MECHANISM"], "scram-sha-512"), username: user, password: pass };
  }
  if (env("KAFKA_SSL") === "true") cfg.ssl = true;
  return cfg;
}

// Log the names (never the values) of the env vars the app has read so far.
function logEnvRead() {
  console.log("[env] read: %s", [...readNames].sort().join(", ") || "(none)");
}

const isDryRun = () => env("DRY_RUN") === "true";

// Producer with connect(), send(topic, [{key, value}]), disconnect().
// In DRY_RUN it prints one line per message and never touches Kafka.
function createProducer(clientId) {
  const cfg = kafkaConfig(clientId);
  const dry = isDryRun();
  if (dry) {
    return {
      dry: true,
      async connect() { console.log("[kafka] DRY_RUN, messages are printed, not produced"); },
      async send(topic, messages) {
        for (const m of messages) console.log("[dry] %s %s %s", topic, m.key, typeof m.value === "string" ? m.value : JSON.stringify(m.value));
      },
      async disconnect() {},
    };
  }
  const { Kafka } = require("kafkajs"); // loaded late so tests and DRY_RUN do not need a broker
  const producer = new Kafka(cfg).producer();
  console.log("[kafka] brokers=%s sasl=%s ssl=%s", cfg.brokers.length, !!cfg.sasl, !!cfg.ssl);
  return {
    dry: false,
    kafka: new Kafka(cfg),
    connect: () => producer.connect(),
    async send(topic, messages) {
      await producer.send({
        topic,
        messages: messages.map((m) => ({ key: String(m.key), value: typeof m.value === "string" ? m.value : JSON.stringify(m.value) })),
      });
    },
    disconnect: () => producer.disconnect(),
  };
}

// Never let one bad poll crash the app: log and keep the timer running.
function pollForever(name, fn, seconds) {
  const run = async () => {
    const t0 = Date.now();
    try { await fn(); } catch (e) { console.error("[%s] poll error: %s", name, e.message); }
    console.log("[%s] poll done in %d ms", name, Date.now() - t0);
  };
  run();
  return setInterval(run, Math.max(5, Number(seconds) || 60) * 1000);
}

module.exports = { kafkaConfig, env, first, logEnvRead, isDryRun, createProducer, pollForever };
