// Kafka client config from environment.
// Accepts the names used by Condense's own Library connectors (KAFKA_BROKERS,
// KAFKA_BOOTSTRAP_SERVER_URL, KAFKA_USERNAME/KAFKA_PASSWORD) plus common aliases.
const env = (k, d) => (process.env[k] !== undefined && process.env[k] !== "" ? process.env[k] : d);
const first = (keys, d) => { for (const k of keys) { const v = env(k); if (v !== undefined) return v; } return d; };
function kafkaConfig(clientId) {
  const brokers = first(["KAFKA_BROKERS", "KAFKA_BOOTSTRAP_SERVER_URL", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER"], "localhost:9092")
    .split(",").map(s => s.trim()).filter(Boolean);
  const cfg = { clientId: env("KAFKA_CLIENT_ID", clientId), brokers, connectionTimeout: 10000, requestTimeout: 30000 };
  const user = first(["KAFKA_USERNAME", "KAFKA_SASL_USERNAME"]);
  const pass = first(["KAFKA_PASSWORD", "KAFKA_SASL_PASSWORD"]);
  if (user && pass) {
    cfg.sasl = { mechanism: first(["KAFKA_SASL_MECHANISM"], "scram-sha-512"), username: user, password: pass };
    if (env("KAFKA_SSL") === "true") cfg.ssl = true;
  }
  // Log env var names (never values) so the Condense logs show what the platform injected.
  console.log("[kafka] brokers=%s sasl=%s envKeys=%s", brokers.join(","), !!cfg.sasl,
    Object.keys(process.env).filter(k => /KAFKA|TOPIC|BROKER/i.test(k)).join(","));
  return cfg;
}
module.exports = { kafkaConfig, env, first };
