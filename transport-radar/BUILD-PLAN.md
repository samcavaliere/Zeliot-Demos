# Plan B: Claude Code builds the Corridor Disruption Radar

VAPR was having problems, so Claude Code writes the apps instead. Claude Code works in the public repo
`samcavaliere/Zeliot-Demos` and opens a pull request for each phase. Sam merges it, then loads each app into
Condense and deploys it. Seven phases, with one prompt per phase you can paste into Claude Code.

## 0. One-time setup

You can run Claude Code in either of two places. Both publish to the same repo.

**Option A: Claude Code on the web (claude.ai/code). Recommended.** Nothing to install, and GitHub access is already set up.
1. Open claude.ai/code and start a session on `samcavaliere/Zeliot-Demos`.
2. The Claude GitHub App must be installed on the repo: https://github.com/apps/claude/installations/select_target
3. Leave the environment's network on the default allowlist. The build doesn't need the feed hosts.
   Tests run on saved fixtures, and the fixtures get captured once on your iMac (Option B, step 4) or in DRY_RUN on Condense.

**Option B: Claude Code on the iMac (terminal)**
1. Install: `npm install -g @anthropic-ai/claude-code` (Node 20+ required; `brew install node@20` if needed).
2. GitHub CLI: `brew install gh`, then `gh auth login`, then pick GitHub.com, HTTPS, and sign in with the browser.
   Pick scopes `repo` and `workflow`.
3. Clone and set your identity:
   ```
   gh repo clone samcavaliere/Zeliot-Demos ~/code/Zeliot-Demos
   cd ~/code/Zeliot-Demos
   git config user.name "Sam Cavaliere"
   git config user.email "<your GitHub noreply address>"
   ```
   Use the GitHub noreply address (GitHub, Settings, Emails) so your real email isn't public in commit history.
4. Start Claude Code in the repo: `claude`. It reads `transport-radar/CLAUDE.md` once it works in that folder.

**GitHub repo settings (once, in the browser):**
- Settings, Branches: add a rule for `main` that requires a pull request and requires the `transport-radar` check to pass.
- Settings, Code security: turn on Secret scanning and Push protection. That's free on public repos, and it blocks
  a push that contains a known token format.
- Nothing secret goes in the repo or in GitHub Actions secrets. Kafka credentials live only in the Condense deploy forms.

## The phases

Run them in order and merge each pull request before starting the next. Every prompt starts with the same line so
Claude Code loads the rules.

### Phase 1: shared library and repo plumbing
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/lib.
Create transport-radar/apps/lib with kafka.js (copy the env handling from risk-radar-demo/risk-radar/kafka.js),
http.js (tiny health server on HTTP_PORT), corridors.js (load CORRIDORS_URL, cache 1 hour, fall back to the local
corridors.json), geo.js (inside-corridor test exactly as SPEC.md says, with unit tests matching page/score.py on 10 sample points).
Add transport-radar/package.json with scripts: sync-lib (copy apps/lib into every apps/*/lib), sync-page
(copy page/corridor-radar.html.gz into apps/corridor-radar/), test (run node --test in every app).
Make sure .github/workflows/transport-radar.yml passes. Open a PR.
```

### Phase 2: airport connectors
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/air.
apps/metar-source already exists (built Dec 15). Review it against SPEC.md, move it onto apps/lib, add tests.
Build apps/faa-airport-status-source per SPEC.md, with Dockerfile
(node:20-alpine, like risk-radar-demo/risk-radar/Dockerfile), package.json, index.js, a DRY_RUN mode, a capture script,
and node --test tests on saved fixtures. For FAA, include a fixture with a ground stop, a ground delay program, a delay and
a closure. Run sync-lib. Open a PR and list the env fields Condense will need for each app.
```

### Phase 3: rail connector
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/rail.
Build apps/rail-trains-source (Amtrak + VIA Rail) per SPEC.md, same structure as phase 2. Test the minutes-late logic
for both feeds, the change rules (5 minutes, 10 km) and the "ended" message. Open a PR.
```

### Phase 4: road connector
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/roads.
Build apps/road-events-source with WZDx (FEED_LIST) and Open511 (OPEN511_LIST) per SPEC.md. One fixture per feed shape
(WZDx 3.x, WZDx 4.x, Open511). Test active-window filtering, impact mapping, midpoint, interstate flag and "cleared". Open a PR.
```

### Phase 5: Canada and Mexico alerts
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/na-alerts.
Build apps/na-alerts-source (Environment Canada + SMN CAP) per SPEC.md. Watch the SMN polygon order (lat first).
Simplify polygons to at most 40 points. Test expiry and Cancel messages. Open a PR.
```

### Phase 6: the transform and the page
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/radar.
Build apps/corridor-radar per SPEC.md: consumer with REPLAY_HOURS seek, bounded state, scoring, publish on change, DLQ,
and HTTP with /health, /feed and the gzipped page. Add REPLAY_FILE mode.
Write a test that feeds page/data/compact.json and page/data/extra.json through the scorer and checks the corridor scores
equal page/score.py's output (run python3 page/score.py to get the expected numbers).
Run sync-page and sync-lib. Start it with REPLAY_FILE and check that http://localhost:8080/ shows the map with the LIVE badge.
Open a PR with a screenshot.
```

### Phase 7 (optional): OpenSky aircraft counts
```
Read transport-radar/CLAUDE.md and SPEC.md. Branch transport/opensky.
Build apps/opensky-aircraft-source per SPEC.md with the 429 back-off. Open a PR.
```

## Loading each app into Condense (Sam, after each merge)

Use the update flow that worked for the parametric demo:
1. Condense, workspace Weather and Transportation, Applications, open the app's draft (or Create, Node).
2. F1, then "Terminal: Create New Terminal", and run:
   ```
   git clone --depth 1 https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
   rm -rf /home/condense/workspace/* && cp -r /tmp/zd/transport-radar/apps/<app-name>/. /home/condense/workspace/
   ```
3. Publish Application, then Create New the first time or Update Existing after that, with a new version number.
   The build takes about 1.5 minutes.
4. In the Deploy form, set the ENV fields from the PR description. Type the Kafka password yourself.
   Give corridor-radar CPU 500m and RAM 256 MB, and turn on its HTTPS ingress on 8080.
5. Check the connector's Logs. You should see one "poll" line per interval, or "Scoring run complete" for the transform.

Deploy order: the four connectors (METAR, FAA, rail, roads), then na-alerts, then corridor-radar.
The NWS Alerts connector is already running.

## Done means

- The corridor-radar ingress URL opens the map with a green LIVE badge, and the events counter climbs between refreshes.
- Every source tile shows a green dot (OpenSky stays grey if you skip phase 7).
- `?replay` on the same link shows the recorded snapshot.
- The pipeline is visible in Condense as connectors feeding one transform.
