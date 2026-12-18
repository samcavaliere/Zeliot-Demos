// Load corridors.json from CORRIDORS_URL, cache it for an hour, and fall back to a local copy.
const fs = require("fs");
const path = require("path");
const { getJson } = require("./http");

const DEFAULT_URL = "https://raw.githubusercontent.com/samcavaliere/Zeliot-Demos/main/transport-radar/corridors.json";
const TTL_MS = 60 * 60 * 1000;

let cache = null; // { at, data }

function localCandidates() {
  return [
    process.env.CORRIDORS_FILE,
    path.join(__dirname, "..", "corridors.json"), // copied next to an app
    path.join(__dirname, "..", "..", "corridors.json"), // apps/lib inside transport-radar
  ].filter(Boolean);
}

function loadLocal() {
  for (const p of localCandidates()) {
    try {
      return JSON.parse(fs.readFileSync(p, "utf8"));
    } catch (_) { /* try the next one */ }
  }
  return null;
}

function valid(d) {
  return d && Array.isArray(d.corridors) && d.corridors.length > 0 && d.airports && typeof d.airports === "object";
}

// Returns { corridors, airports, ... } (the whole file). Never throws if any copy is available.
async function loadCorridors({ force = false } = {}) {
  if (!force && cache && Date.now() - cache.at < TTL_MS) return cache.data;
  const url = process.env.CORRIDORS_URL || DEFAULT_URL;
  try {
    const data = await getJson(url, { timeoutMs: 15000 });
    if (!valid(data)) throw new Error("unexpected corridors file shape");
    cache = { at: Date.now(), data };
    return data;
  } catch (e) {
    console.warn("[corridors] fetch failed (%s), using fallback", e.message);
  }
  if (cache) return cache.data; // stale but real
  const local = loadLocal();
  if (valid(local)) {
    cache = { at: Date.now() - TTL_MS + 5 * 60 * 1000, data: local }; // retry the URL in 5 minutes
    return local;
  }
  throw new Error("no corridors available from CORRIDORS_URL or a local file");
}

function resetCache() { cache = null; }

module.exports = { loadCorridors, resetCache, DEFAULT_URL };
