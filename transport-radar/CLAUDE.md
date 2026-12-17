# Corridor Disruption Radar: instructions for Claude Code

This folder holds the transportation demo for Zeliot Condense. Claude Code builds it, not VAPR.
Read this file first, then `SPEC.md` (what to build) and `BUILD-PLAN.md` (the order to build it in).

## What the demo is

A live North America map of 15 freight corridors. Each corridor gets a score from 0 to 100,
built from weather, air, rail and highway feeds. Six input connectors write to Kafka topics, and
one transform (`corridor-radar`) scores the corridors and serves the map page at `/` and its data at `/feed`.
Everything runs as custom applications in Condense, which builds each app from its folder's Dockerfile.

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
- Node 20, CommonJS, `kafkajs` 2.2.4. Keep dependencies to `kafkajs` unless there is a strong reason.
- Every app listens on `HTTP_PORT` (default 8080) with at least `GET /health` returning `{"ok":true}`.
- Every app logs the names of the env vars it read on start, never their values.
- Catch and log every poll error and keep running. One bad feed or one bad record must never crash an app.
- Unparseable records go to the DLQ topic (`tr.dlq`) from the transform, not to the floor.

## Layout

```
transport-radar/
  CLAUDE.md            this file
  SPEC.md              feeds, topics, message shapes, scoring, /feed contract
  BUILD-PLAN.md        phases, each with a prompt you can run
  corridors.json       15 corridors (built by make_corridors.py; do not edit by hand)
  airports.json        airport coordinates used by make_corridors.py
  make_corridors.py    rebuilds corridors.json
  page/                the finished map page (do not rewrite it; see below)
    radar.html         page source
    build.py           inlines map data and a recorded snapshot -> corridor-radar.html(.gz)
    score.py           scores the recorded snapshot with the same rules as the transform
  apps/                one folder per Condense app (you create these)
    lib/               shared kafka.js, http.js, corridors.js, geo.js (copied into each app at build)
    metar-source/
    faa-airport-status-source/
    rail-trains-source/        Amtrak + VIA Rail
    road-events-source/        state WZDx feeds + DriveBC Open511
    na-alerts-source/          Environment Canada + Mexico SMN alerts
    opensky-aircraft-source/   optional
    corridor-radar/            the transform, serves the page and /feed
```

Each app folder must build on its own (`docker build apps/<name>`), because Condense builds one folder at a time.
So `lib/` is copied into each app by `npm run sync-lib` at the repo level, and the copies are committed.

The NWS alerts connector already exists and runs in Condense (`parametric-demo/nws-alerts-source`, topic `wx.alerts.raw`). Reuse it, don't rebuild it.

## The map page is already done

`page/corridor-radar.html.gz` is the finished page. The transform serves it as is. Only change `page/radar.html`
if the user asks for a page change, then run `python3 page/build.py` and commit both outputs.
The page reads `/feed` every 30 seconds. It shows LIVE when the feed is fresh, stale when the last score is older
than 5 minutes, and RECORDED (its built-in snapshot) when `/feed` can't be reached or the URL ends in `?replay`.

## Testing

- `node --test` in each app. Tests use saved sample payloads in `apps/<name>/test/fixtures/`, never the network.
- Capture fixtures once from the real feeds with `npm run capture` (a small script per app). Commit the fixtures.
- Each app has a `DRY_RUN=true` mode that polls the real feed and prints messages instead of producing to Kafka.
  Use it to prove a connector works end to end without a broker.
- The transform has a `REPLAY_FILE` mode that loads `page/data/snapshot.json`-style input and serves `/feed`
  from it, so the page can be checked locally: `HTTP_PORT=8080 REPLAY_FILE=... node index.js`, then open
  `http://localhost:8080/`.

## Git and GitHub

- Default branch is `main`. Work on a branch named `transport/<short-topic>`, open a pull request, and let the user merge.
- Small commits with plain messages that say what changed.
- After a merge to `main`, connectors that load `corridors.json` by URL should use
  `https://raw.githubusercontent.com/samcavaliere/Zeliot-Demos/main/transport-radar/corridors.json`.
- Never force-push `main`. Never rewrite history that is already pushed.

## What only the user can do

- Sign in to Condense, paste the Kafka password into each deploy form, and press Deploy.
- Merge pull requests.
- Request free API keys (Ontario 511, Alberta 511, 511.org, DriveTexas) if we add those feeds.
Claude Code prepares everything else and gives the user a short checklist for these steps.
