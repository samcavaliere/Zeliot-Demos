# IROP Aircraft Recovery (Myopic vs Rolling): instructions for Claude Code

This folder holds the airline disruption recovery demo for Zeliot Condense. It follows the same
house pattern as `transport-radar/`: Claude Code builds the apps, Claude Desktop (browser or computer
control) signs in and deploys them into Condense, because Claude Code cannot reach the Condense website.
Read this file first, then `SPEC.md` (what the model and apps do), `BUILD-PLAN.md` (the phases) and,
when it's time to deploy, `DEPLOY.md`.

## What the demo is

A comparative dashboard: pick one or more flights to ground, pick a grounding duration (default 4
hours), and the system solves the same disruption two ways at once. A Myopic (single-day) solve plans
only for Day 1 and cannot see Day 2 at all. A Rolling (two-day) solve optimizes Day 1 and Day 2 jointly.
Both plans are then checked from scratch by an independent feasibility checker against the four hard
rules (aircraft type matching, 45 minute minimum turn, airport continuity, overnight maintenance
completion). The point: the Myopic plan often looks complete and even cheaper today, but fails the Day 2
check (an aircraft stranded at the wrong city for its own maintenance, or a maintenance completion
that runs past tomorrow's first departure). The Rolling plan costs more today but is actually flyable.

This is built from `irop-recovery-condense-demo-instructions.md` (the uploaded brief). Section 6.3 of
that brief flags that OSI's original dataset (exact timestamps, cost weights, the full 29-flight list)
is not available, only named fragments (flights F202, F203, F204, F303, F311, F312, F401, F503;
aircraft A2, A3, B1, B2; airports Winnipeg and Calgary). `solver/schedule.js` is the synthetic network
Claude Code built to satisfy that gap: every named entity is present, the undisrupted baseline is
100% feasible, and all three benchmark scenarios in Section 3 reproduce the documented qualitative
pattern (Myopic looks complete, Rolling is the one that is actually feasible). The exact minute counts
and dollar costs are illustrative, not OSI's.

The brief also calls for Python + IBM DOcplex + CPLEX. CPLEX is a commercial, licensed solver this
build cannot install without the user's license. `solver/model.js` solves the same mixed-integer
program with the open source `javascript-lp-solver` instead; see that file's header comment for exactly
how to swap in DOcplex/CPLEX later without touching the rest of the pipeline.

## This repo is public

`samcavaliere/Zeliot-Demos` is a public GitHub repository. Anything committed here is visible to anyone.

- Never commit secrets: no Kafka passwords, usernames, broker IPs or hostnames, API keys, tokens or `.env` files.
- Kafka settings come only from environment variables (see `SPEC.md`). Defaults in code may say `localhost:9092`, nothing real.
- Don't name clients or prospects in code, commits or docs.
- Run `git diff --cached` before every commit and look for anything that looks like a credential.
- CI runs a secret scan (gitleaks) on every push. If it fails, fix the commit; never add an allowlist entry to get past it.

## House rules

- No em dashes anywhere: code comments, README text, page text, commit messages. Use commas, periods or parentheses.
- Plain, short sentences in user-facing text.
- Node 20, CommonJS, `kafkajs` 2.2.4. The solver also uses `javascript-lp-solver` (documented above); keep other dependencies to a minimum.
- Every app listens on `HTTP_PORT` (default 8080) with at least `GET /health` returning `{"ok":true, ...}`.
- Every app logs the names of the env vars it read on start, never their values.
- Catch and log every error and keep running. A bad disruption request must never crash the transform; send it to the DLQ topic (`irop.dlq`) instead.

## Layout

```
irop-recovery-demo/
  CLAUDE.md            this file
  SPEC.md              the model, the apps, the /feed and /disrupt contracts
  BUILD-PLAN.md        phases, each with a prompt you can run
  DEPLOY.md            the runbook for Claude Desktop, written after the build is merged
  solver/              the dual-horizon model, the independent feasibility checker, and their tests
                        (framework-agnostic Node, no Kafka, no HTTP: runnable and testable on its own)
  page/                the comparative Gantt dashboard (source of truth; edit here, then `npm run sync-page`)
  apps/                one folder per Condense app (you create these)
    lib/                shared kafka.js, http.js (copied into each app by `npm run sync-lib`)
    irop-schedule-source/  Source: publishes the baseline schedule, relays dashboard triggers to Kafka
    irop-recovery/          Transform: runs solver/, serves the dashboard at / and data at /feed
```

Each app folder must build on its own (`docker build apps/<name>`), because Condense builds one folder
at a time. `lib/` is copied into each app by `npm run sync-lib`, the solver is copied into
`apps/irop-recovery/solver` by `npm run sync-solver`, and the dashboard page is copied into
`apps/irop-recovery/page` by `npm run sync-page`. All three copies are committed. Run `npm run sync` at
the repo root to refresh all of them after changing `solver/`, `apps/lib/`, or `page/dashboard.html`.

## The solver is the part that matters

Build and test `solver/` before touching the Condense apps. It has no Kafka and no HTTP dependency, so
`node --test` inside `solver/` is the fastest feedback loop. `solver/model.js`'s header comment explains
the mixed-integer formulation (flight-to-aircraft assignment, delay, cancel) and why every pair of
candidate flights, not just time-adjacent ones, needs a constraint (two different aircraft's flights can
tie or interleave in time without ever being each other's real next leg). `solver/feasibility.js` is
deliberately a second, independent pass: it does not import anything from `model.js`'s constraint logic,
it rebuilds the actual flight-by-flight state a result implies and rechecks it against the four hard
rules from scratch, exactly as the brief's Section 2 asks for.

## Testing

- `node --test` in `solver/` and in each app. The solver's tests run the three benchmark scenarios
  (`solver/test/scenarios.test.js`) and assert the pattern, not exact figures (see above).
- Each app has a `DRY_RUN=true` mode that skips the Kafka connection and logs what it would have sent.
  `apps/irop-recovery/test/http.test.js` runs the whole transform in DRY_RUN and drives it over HTTP.
- The transform has a `REPLAY_FILE` mode that loads a saved comparison JSON and serves it from `/feed`
  immediately on start, for checking the dashboard without running a disruption first.
- `npm run sync && npm run test` at the repo root runs everything.

## Git and GitHub

- Default branch is `main`. Work on a branch named `irop/<short-topic>`, open a pull request, and let the user merge.
- Small commits with plain messages that say what changed.
- Never force-push `main`. Never rewrite history that is already pushed.

## What only the user can do

- Sign in to Condense, paste the Kafka password into each deploy form, and press Deploy (see `DEPLOY.md`).
- Merge pull requests.
Claude Code prepares everything else and gives the user a short checklist for these steps.
