// Baseline two-day, four-airport, five-aircraft network.
//
// The source instructions (irop-recovery-condense-demo-instructions.md, Section 6.3) flag that OSI's
// original demo data (exact timestamps and cost weights for all 29 flights) is not in the notebook.
// This file is the synthetic network Claude built to satisfy that gap: it includes every named entity
// the benchmark scenarios require (flights F202, F203, F204, F303, F311, F312, F401, F503; aircraft
// A2, A3, B1, B2; airports Winnipeg and Calgary) plus the remaining flights, aircraft and airports
// needed to reach 5 aircraft / 29 flights / 2 days / 4 airports. Times are illustrative, not OSI's.
//
// All times are minutes from Day 1 00:00 (Day 2 00:00 = 1440). Every flight is a 70 minute block.
// Every aircraft flies on a 120 minute cadence (70 min block + 50 min turn, above the 45 min minimum),
// so turn time is satisfied by construction in the undisrupted baseline.

"use strict";

const AIRPORTS = ["WPG", "YYC", "YEG", "YQR"]; // Winnipeg, Calgary, Edmonton, Regina

const BLOCK_MIN = 70;
const CADENCE_MIN = 120;
const MIN_TURN_MIN = 45;
const DAY1_START = 360; // 06:00
const DAY2_START = 1800; // 06:00 Day 2 (Day 2 00:00 = 1440)
const DAY2_MIDNIGHT = 1440;

// Maintenance: begins on arrival at the aircraft's maintenance city (or at MAINT_EARLIEST if the
// aircraft arrives before the bay opens), takes MAINT_DURATION_MIN, and must finish before the
// aircraft's first Day 2 departure from that city.
const MAINT_EARLIEST = 1260; // 21:00, bay doesn't open before this even for an early arrival
const MAINT_DURATION_MIN = 240; // 4 hours

// aircraft: id, type (A|B), maintenance city
const AIRCRAFT = [
  { id: "A1", type: "A", maintCity: "WPG" },
  { id: "A2", type: "A", maintCity: "YQR" },
  { id: "A3", type: "A", maintCity: "YEG" },
  { id: "B1", type: "B", maintCity: "YQR" },
  { id: "B2", type: "B", maintCity: "YYC" },
];

// Per aircraft: [day1 city chain, day2 city chain]. A chain of N cities yields N-1 flights.
const ROUTES = {
  A1: { day1: ["WPG", "YYC", "YEG", "WPG"], day2: ["WPG", "YQR", "YYC"] },
  A2: { day1: ["WPG", "YYC", "YQR", "WPG", "YQR"], day2: ["YQR", "WPG", "YYC"] },
  A3: { day1: ["YEG", "WPG", "YQR", "YEG"], day2: ["YEG", "WPG", "YQR", "YYC"] },
  B1: { day1: ["YQR", "WPG", "YYC", "YQR"], day2: ["YQR", "YEG", "WPG", "YQR"] },
  B2: { day1: ["YYC", "YEG", "YQR", "YEG", "YYC"], day2: ["YYC", "WPG", "YYC"] },
};

// Explicit flight numbers per aircraft, in order, so the spec's named flights land where the
// benchmark scenarios need them. Counts must match ROUTES chain lengths minus 1.
const FLIGHT_NUMBERS = {
  A1: { day1: ["F101", "F102", "F103"], day2: ["F111", "F112"] },
  A2: { day1: ["F201", "F202", "F203", "F204"], day2: ["F211", "F212"] },
  A3: { day1: ["F301", "F302", "F303"], day2: ["F311", "F312", "F313"] },
  B1: { day1: ["F401", "F402", "F403"], day2: ["F411", "F412", "F413"] },
  B2: { day1: ["F501", "F502", "F503", "F504"], day2: ["F511", "F512"] },
};

// Most aircraft start Day 1 at 06:00. B1 starts its Day 1 chain in the late afternoon instead: with the
// ordinary 290-ish minute margin before the maintenance bay closes, a 4 hour grounding on an 06:00
// start has nowhere near enough reach to threaten Day 2 (the margin is many hours). Pushed to a late
// start, the same 4 hour grounding, plus the knock-on delay to B1's own remaining flights, is enough to
// run past B1's maintenance completion deadline, exactly the "looks fine today, breaks tomorrow morning"
// case Section 3's Scenario 1 describes. B1's baseline (undisrupted) margin before the bay closes is
// still comfortably positive, so the undisrupted schedule stays feasible.
const DAY1_START_OVERRIDE = { B1: 1200, B2: 1000 };

function buildFlights() {
  const flights = [];
  for (const ac of AIRCRAFT) {
    for (const day of ["day1", "day2"]) {
      const chain = ROUTES[ac.id][day];
      const numbers = FLIGHT_NUMBERS[ac.id][day];
      const base = day === "day1" ? DAY1_START_OVERRIDE[ac.id] || DAY1_START : DAY2_START;
      for (let i = 0; i < chain.length - 1; i++) {
        const dep = base + i * CADENCE_MIN;
        flights.push({
          id: numbers[i],
          aircraft: ac.id,
          type: ac.type,
          day: day === "day1" ? 1 : 2,
          from: chain[i],
          to: chain[i + 1],
          dep,
          arr: dep + BLOCK_MIN,
          seq: i, // position in this aircraft's chain for that day
        });
      }
    }
  }
  flights.sort((a, b) => a.dep - b.dep);
  return flights;
}

const FLIGHTS = buildFlights();

function flightsByAircraft(aircraftId) {
  return FLIGHTS.filter((f) => f.aircraft === aircraftId).sort((a, b) => a.dep - b.dep);
}

function sameTypeAircraft(type) {
  return AIRCRAFT.filter((a) => a.type === type).map((a) => a.id);
}

// Designated swap partner(s) per aircraft. A disruption's candidate pool is the grounded aircraft
// plus its partner(s), not every aircraft of the type: real dispatchers work a disruption with the
// nearest compatible tail, not a network-wide re-plan, and it keeps the recovered pairing (and the
// adjacency simplification in model.js) legible for the demo. A1 has no partner and simply self-absorbs.
const SWAP_PARTNERS = {
  A1: [],
  A2: ["A3"],
  A3: ["A2"],
  B1: ["B2"],
  B2: ["B1"],
};

function swapPartners(aircraftId) {
  return SWAP_PARTNERS[aircraftId] || [];
}

function aircraftById(id) {
  return AIRCRAFT.find((a) => a.id === id);
}

function flightById(id) {
  return FLIGHTS.find((f) => f.id === id);
}

// Maintenance completion time at a city, given the aircraft's actual Day 1 end-of-flying time there.
function maintenanceCompletion(arrivalMin) {
  return Math.max(arrivalMin, MAINT_EARLIEST) + MAINT_DURATION_MIN;
}

module.exports = {
  AIRPORTS,
  AIRCRAFT,
  FLIGHTS,
  BLOCK_MIN,
  CADENCE_MIN,
  MIN_TURN_MIN,
  DAY1_START,
  DAY2_START,
  DAY2_MIDNIGHT,
  MAINT_EARLIEST,
  MAINT_DURATION_MIN,
  flightsByAircraft,
  sameTypeAircraft,
  swapPartners,
  aircraftById,
  flightById,
  maintenanceCompletion,
};
