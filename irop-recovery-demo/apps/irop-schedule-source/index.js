// Condense Source app (spec Section 4, "Flight Schedule & Disruption Events" row): publishes the
// baseline 29-flight schedule once at startup, and relays disruption triggers from the dashboard
// (POST /disrupt) into Kafka as the events the irop-recovery transform consumes.
"use strict";

const fs = require("fs");
const path = require("path");
const { Kafka } = require("kafkajs");
const { kafkaConfig, env } = require("./lib/kafka");
const { startServer } = require("./lib/http");

const OUTPUT_TOPIC_SCHEDULE = env("SCHEDULE_TOPIC", "irop.schedule.baseline");
const OUTPUT_TOPIC_DISRUPTIONS = env("DISRUPTIONS_TOPIC", "irop.disruptions.raw");
const DRY_RUN = env("DRY_RUN") === "true";

const schedule = JSON.parse(fs.readFileSync(path.join(__dirname, "schedule.json"), "utf8"));

let producer = null;
let publishedBaseline = false;
let disruptionsRelayed = 0;

async function getProducer() {
  if (DRY_RUN) return null;
  if (producer) return producer;
  const kafka = new Kafka(kafkaConfig("irop-schedule-source"));
  producer = kafka.producer();
  await producer.connect();
  return producer;
}

async function publishBaseline() {
  const message = {
    type: "schedule.baseline",
    ...schedule,
    published_at: new Date().toISOString(),
  };
  if (DRY_RUN) {
    console.log("[dry-run] would publish baseline schedule:", schedule.flights.length, "flights");
  } else {
    const p = await getProducer();
    await p.send({
      topic: OUTPUT_TOPIC_SCHEDULE,
      messages: [{ key: "baseline", value: JSON.stringify(message) }],
    });
    console.log("[source] published baseline schedule: %d flights", schedule.flights.length);
  }
  publishedBaseline = true;
}

async function relayDisruption(disruptions) {
  const message = {
    type: "disruption.trigger",
    disruptions, // [{flightId, groundHours}]
    triggered_at: new Date().toISOString(),
  };
  if (DRY_RUN) {
    console.log("[dry-run] would relay disruption:", JSON.stringify(disruptions));
  } else {
    const p = await getProducer();
    await p.send({
      topic: OUTPUT_TOPIC_DISRUPTIONS,
      messages: [{ key: disruptions.map((d) => d.flightId).join("+"), value: JSON.stringify(message) }],
    });
  }
  disruptionsRelayed++;
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => resolve(body));
    req.on("error", reject);
  });
}

async function routes(req, res) {
  const urlPath = (req.url || "/").split("?")[0];

  if (req.method === "GET" && urlPath === "/schedule") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(schedule));
    return true;
  }

  if (req.method === "POST" && urlPath === "/disrupt") {
    try {
      const body = await readBody(req);
      const payload = JSON.parse(body || "{}");
      const disruptions = Array.isArray(payload.disruptions) ? payload.disruptions : [payload];
      for (const d of disruptions) {
        if (!d.flightId || !d.groundHours) throw new Error("each disruption needs flightId and groundHours");
      }
      await relayDisruption(disruptions);
      res.writeHead(202, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, relayed: disruptions.length }));
    } catch (e) {
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, error: e.message }));
    }
    return true;
  }

  return false;
}

startServer({
  health: () => ({ publishedBaseline, disruptionsRelayed, dryRun: DRY_RUN }),
  routes,
});

publishBaseline().catch((e) => console.error("[source] failed to publish baseline:", e.message));
