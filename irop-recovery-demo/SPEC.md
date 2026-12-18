# IROP Recovery demo: build spec

## Environment variables

| Name | Meaning | Default | Used by |
| --- | --- | --- | --- |
| `KAFKA_BROKERS` | comma list of bootstrap servers | `localhost:9092` | both apps |
| `KAFKA_USERNAME` | SASL user | none (no SASL) | both apps |
| `KAFKA_PASSWORD` | SASL password, Password type in Condense | none | both apps |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` or `scram-sha-256` | `scram-sha-512` | both apps |
| `KAFKA_SSL` | `true` to use TLS | `false` | both apps |
| `HTTP_PORT` | health and dashboard server port | `8080` | both apps |
| `SCHEDULE_TOPIC` | baseline schedule topic | `irop.schedule.baseline` | both apps |
| `DISRUPTIONS_TOPIC` | disruption trigger topic | `irop.disruptions.raw` | both apps |
| `OUTPUT_TOPIC` | recovery plan topic the transform writes | `irop.recovery.plans` | irop-recovery |
| `DLQ_TOPIC` | dead letter topic for disruptions the solver could not process | `irop.dlq` | irop-recovery |
| `DRY_RUN` | `true` skips the Kafka connection and logs what would have been sent | `false` | both apps |
| `REPLAY_FILE` | path to a saved comparison JSON, served from `/feed` on start | none | irop-recovery |

Condense does not inject Kafka settings into custom apps, so each app declares these fields itself.
Accept the aliases `KAFKA_BOOTSTRAP_SERVER_URL`, `KAFKA_BOOTSTRAP_SERVERS` and
`KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` too (`apps/lib/kafka.js`, copied from
`risk-radar-demo/risk-radar/kafka.js`, already handles this).

## Topics

| Topic | Written by | Consumed by | One message is |
| --- | --- | --- | --- |
| `irop.schedule.baseline` | `irop-schedule-source`, once at startup | `irop-recovery` (observability only) | the full baseline schedule: airports, aircraft, 29 flights |
| `irop.disruptions.raw` | `irop-schedule-source`, relaying the dashboard's trigger | `irop-recovery` | `{type:"disruption.trigger", disruptions:[{flightId, groundHours}], triggered_at}` |
| `irop.recovery.plans` | `irop-recovery` | (Sink: the dashboard reads the same data over HTTP instead, see below) | the full comparison object, see `solver/recover.js` |
| `irop.dlq` | `irop-recovery` | as needed | `{disruptions, error, at}` for a disruption the solver could not solve |

The dashboard's "Run Recovery" button is interactive and needs an immediate answer, so it calls
`POST /disrupt` on `irop-recovery` directly rather than waiting on a Kafka round trip. The transform
still relays the same event through `irop-schedule-source` into `irop.disruptions.raw` and consumes it
there too, so the pipeline is visible in Condense as Source feeding Transform like any other demo in
this repo, and so a disruption injected some other way (a future GDS webhook, for example) is handled
identically to one injected from the dashboard.

## The model (`solver/`)

`solver/schedule.js` is the baseline network: 5 aircraft (`A1`, `A2`, `A3` Type A; `B1`, `B2` Type B),
29 flights across 2 days, 4 airports (`WPG` Winnipeg, `YYC` Calgary, `YEG` Edmonton, `YQR` Regina).
Every flight is a 70 minute block; the minimum turn is 45 minutes. Each aircraft has a designated
maintenance city; maintenance begins on arrival there (or at a fixed earliest bay-open time, whichever
is later) and takes a fixed duration, and must complete before that aircraft's first Day 2 departure.
See `CLAUDE.md` for why the exact times and costs are synthetic.

`solver/model.js` builds and solves the mixed-integer program for one disruption set and one horizon
(`"myopic"` restricts the candidate pool to Day 1; `"rolling"` includes Day 2 and enforces the
maintenance boundary rule inside the model). Read its header comment before changing it: the all-pairs
constraint structure, the anchor constraint for each candidate aircraft's real starting position, and
the maintenance-city rule at the Day 1 / Day 2 boundary are all load-bearing, not incidental.

`solver/feasibility.js` is the independent checker: given a solved result, it rebuilds the actual
flight-by-flight state (recovered assignments for pool flights, untouched baseline for everything else)
and rechecks type matching, turn time, continuity and maintenance completion from scratch.

`solver/recover.js` ties the two together into one comparison object:

```
{
  disruptions: [{flightId, groundHours}],
  group: [aircraftId, ...],
  decidedAt: ISO timestamp,
  myopic:  { horizon, solverStatus, objectiveCost, totalDelayMin, swaps, cancellations,
             feasible, violations, day2CascadeDelays, assignments, delays, pool },
  rolling: { ...same shape... }
}
```

## HTTP (both apps, `Access-Control-Allow-Origin: *`)

- `GET /health` (both apps): `{ok:true, ...}` plus app-specific counters.
- `GET /schedule` (both apps): the baseline schedule, `{airports, aircraft, flights}`.
- `POST /disrupt` (both apps): body `{disruptions:[{flightId, groundHours}]}` (a single
  `{flightId, groundHours}` is also accepted). `irop-schedule-source` relays it to Kafka and returns
  `{ok:true, relayed}`. `irop-recovery` solves it synchronously and returns the full comparison object.
- `GET /feed` (irop-recovery only, `Cache-Control: no-store`): `{taken, stats, latest}`, where `latest`
  is the most recent comparison object (or `null` before the first disruption).
- Any other `GET` on `irop-recovery` returns `page/dashboard.html`.

## The dashboard (`page/dashboard.html`)

A left-hand flight list (click to select one or more), a grounding duration dropdown (default 4 hours),
and a Run Recovery button that posts to `/disrupt`. Two panels, Myopic and Rolling, each with: solver
status, a feasible/fails-Day-2-check badge, a red warning block listing the independent checker's
violations in plain language when infeasible, KPIs (cost, total delay, swaps, cancellations), and a
Gantt timeline per aircraft with a dashed midnight line separating Day 1 from Day 2.
