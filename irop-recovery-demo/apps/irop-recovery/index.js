// Condense transform (spec Section 4): consumes disruption events, runs the Myopic and Rolling
// DOcplex-equivalent solves plus the independent feasibility checker (solver/model.js, solver/feasibility.js,
// solver/recover.js), and serves the comparative Gantt dashboard at / and its data at /feed.
"use strict";

const fs = require("fs");
const path = require("path");
const { Kafka } = require("kafkajs");
const { kafkaConfig, env } = require("./lib/kafka");
const { startServer } = require("./lib/http");
const { runComparison } = require("./solver/recover");
const S = require("./solver/schedule");

const INPUT_TOPIC_DISRUPTIONS = env("DISRUPTIONS_TOPIC", "irop.disruptions.raw");
const INPUT_TOPIC_SCHEDULE = env("SCHEDULE_TOPIC", "irop.schedule.baseline");
const OUTPUT_TOPIC = env("OUTPUT_TOPIC", "irop.recovery.plans");
const DLQ_TOPIC = env("DLQ_TOPIC", "irop.dlq");
const DRY_RUN = env("DRY_RUN") === "true";
const REPLAY_FILE = env("REPLAY_FILE");

const baselineSchedule = {
  airports: S.AIRPORTS,
  aircraft: S.AIRCRAFT,
  flights: S.FLIGHTS,
};

const state = {
  started: new Date().toISOString(),
  scheduleSeenAt: null,
  disruptionsIn: 0,
  plansOut: 0,
  dlq: 0,
  latest: null, // the last runComparison() result, what GET /feed serves
};

if (REPLAY_FILE) {
  try {
    state.latest = JSON.parse(fs.readFileSync(REPLAY_FILE, "utf8"));
    console.log("[transform] loaded REPLAY_FILE", REPLAY_FILE);
  } catch (e) {
    console.error("[transform] could not read REPLAY_FILE:", e.message);
  }
}

let producer = null;
async function getProducer() {
  if (DRY_RUN) return null;
  if (producer) return producer;
  const kafka = new Kafka(kafkaConfig("irop-recovery"));
  producer = kafka.producer();
  await producer.connect();
  return producer;
}

async function publishPlan(comparison) {
  state.latest = comparison;
  state.plansOut++;
  if (DRY_RUN) {
    console.log("[dry-run] would publish recovery plan for", comparison.disruptions.map((d) => d.flightId));
    return;
  }
  const p = await getProducer();
  await p.send({
    topic: OUTPUT_TOPIC,
    messages: [{ key: comparison.group.join("+"), value: JSON.stringify(comparison) }],
  });
}

async function handleDisruptionEvent(disruptions, source) {
  try {
    const comparison = runComparison(disruptions);
    await publishPlan(comparison);
    console.log(
      "[transform] %s disruption %s: myopic feasible=%s cost=%d, rolling feasible=%s cost=%d",
      source,
      disruptions.map((d) => d.flightId).join("+"),
      comparison.myopic.feasible,
      comparison.myopic.objectiveCost,
      comparison.rolling.feasible,
      comparison.rolling.objectiveCost
    );
    return comparison;
  } catch (e) {
    console.error("[transform] could not solve disruption, sending to DLQ:", e.message);
    state.dlq++;
    if (!DRY_RUN) {
      const p = await getProducer();
      await p.send({
        topic: DLQ_TOPIC,
        messages: [{ value: JSON.stringify({ disruptions, error: e.message, at: new Date().toISOString() }) }],
      });
    }
    throw e;
  }
}

async function startConsumer() {
  if (DRY_RUN) {
    console.log("[dry-run] skipping Kafka consumer");
    return;
  }
  const kafka = new Kafka(kafkaConfig("irop-recovery"));
  const consumer = kafka.consumer({ groupId: `irop-recovery-${Date.now()}` });
  await consumer.connect();
  await consumer.subscribe({ topics: [INPUT_TOPIC_DISRUPTIONS, INPUT_TOPIC_SCHEDULE], fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        const payload = JSON.parse(message.value.toString());
        if (topic === INPUT_TOPIC_SCHEDULE) {
          state.scheduleSeenAt = new Date().toISOString();
          return;
        }
        if (topic === INPUT_TOPIC_DISRUPTIONS && payload.disruptions) {
          state.disruptionsIn++;
          await handleDisruptionEvent(payload.disruptions, "kafka");
        }
      } catch (e) {
        console.error("[transform] bad message on %s:", topic, e.message);
      }
    },
  });
  console.log("[transform] consuming", INPUT_TOPIC_DISRUPTIONS, "and", INPUT_TOPIC_SCHEDULE);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => resolve(body));
    req.on("error", reject);
  });
}

const PAGE_HTML = fs.readFileSync(path.join(__dirname, "page", "dashboard.html"));

async function routes(req, res) {
  const urlPath = (req.url || "/").split("?")[0];

  if (req.method === "GET" && urlPath === "/schedule") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(baselineSchedule));
    return true;
  }

  if (req.method === "GET" && urlPath === "/feed") {
    res.setHeader("Cache-Control", "no-store");
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ taken: new Date().toISOString(), stats: state, latest: state.latest }));
    return true;
  }

  // The dashboard's "Run Recovery" button posts here for an immediate response. The same event is
  // also relayed through irop-schedule-source into Kafka, so the pipeline's Observe layer sees it
  // flow through Source -> Transform like any other disruption, even though the UI does not wait on it.
  if (req.method === "POST" && urlPath === "/disrupt") {
    try {
      const body = await readBody(req);
      const payload = JSON.parse(body || "{}");
      const disruptions = Array.isArray(payload.disruptions) ? payload.disruptions : [payload];
      for (const d of disruptions) {
        if (!d.flightId || !d.groundHours) throw new Error("each disruption needs flightId and groundHours");
      }
      const comparison = await handleDisruptionEvent(disruptions, "http");
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(comparison));
    } catch (e) {
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, error: e.message }));
    }
    return true;
  }

  if (req.method === "GET" && urlPath === "/") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(PAGE_HTML);
    return true;
  }

  return false;
}

startServer({ health: () => state, routes });
startConsumer().catch((e) => console.error("[transform] consumer failed to start:", e.message));
