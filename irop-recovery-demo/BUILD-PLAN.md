# Build plan: IROP Recovery demo

Status as of this PR: all of this is already built and tested (`node scripts/test-all.js` at the repo
root passes). This file records the phases for anyone picking the work back up, in the same shape as
`transport-radar/BUILD-PLAN.md`.

## 0. One-time setup

Same as `transport-radar/BUILD-PLAN.md` Section 0: Claude Code on the web (claude.ai/code) against
`samcavaliere/Zeliot-Demos`, or on the iMac with the GitHub CLI. Nothing specific to this demo.

## The phases

### Phase 1: the model

```
Read irop-recovery-demo/CLAUDE.md and SPEC.md. Branch irop/solver.
Build solver/schedule.js (the baseline network), solver/model.js (the dual-horizon MIP via
javascript-lp-solver), solver/feasibility.js (the independent checker) and solver/recover.js (ties
them together). Write solver/test/schedule.test.js (baseline feasibility) and
solver/test/scenarios.test.js (the three benchmark scenarios from the brief's Section 3). All tests
must pass with `node --test` inside solver/, with no Kafka and no HTTP involved.
```

### Phase 2: the Condense apps

```
Read irop-recovery-demo/CLAUDE.md and SPEC.md. Branch irop/apps.
Copy apps/lib (kafka.js, http.js) from risk-radar-demo/risk-radar or transport-radar/apps/lib.
Build apps/irop-schedule-source (publishes the baseline schedule once, relays dashboard triggers to
Kafka, DRY_RUN mode) and apps/irop-recovery (consumes disruptions, runs solver/recover.js, serves the
dashboard at / and data at /feed, DRY_RUN and REPLAY_FILE modes). Run npm run sync at the repo root.
Write apps/irop-recovery/test/http.test.js driving the whole transform over HTTP in DRY_RUN with no
Kafka. Make sure .github/workflows/irop-recovery-demo.yml passes. Open a PR.
```

### Phase 3: the dashboard

```
Read irop-recovery-demo/CLAUDE.md and SPEC.md. Branch irop/dashboard.
Build page/dashboard.html: flight list, grounding duration dropdown, Run Recovery button, two panels
(Myopic, Rolling) each with a feasible/fails badge, red warning callouts from the independent checker's
violations, KPIs, and a per-aircraft Gantt timeline with a dashed midnight line. Run npm run sync-page.
Start apps/irop-recovery with DRY_RUN=true, hit POST /disrupt for each of the three benchmark scenarios,
and check the dashboard renders all three (open a PR with screenshots).
```

## Loading each app into Condense (Sam, after each merge)

Same update flow as `transport-radar/BUILD-PLAN.md`: clone the repo into the app's Condense workspace,
copy `irop-recovery-demo/apps/<app-name>/.` into `/home/condense/workspace/`, Publish Application, then
set the Deploy form's fields from `SPEC.md` and type the Kafka password yourself. Deploy order:
`irop-schedule-source` first, then `irop-recovery` (it needs the schedule topic to exist, though it also
tolerates the topic being created on first write if Condense does that automatically).

## Done means

- The `irop-recovery` ingress URL opens the dashboard.
- Selecting F401 and running recovery (4 hours) shows the Myopic panel as cheaper but flagged, and the
  Rolling panel as feasible with a real cost premium and visible Day 2 delay on B1's later flights.
- Selecting F202 shows the same pattern for A2 and A3, with a continuity (wrong overnight city) warning
  on the Myopic panel instead of a maintenance-timing one.
- Selecting both F202 and F503 together shows both effects at once.
- `irop-schedule-source`'s logs show the baseline schedule published once at startup, and a relayed
  disruption event each time Run Recovery is pressed.
