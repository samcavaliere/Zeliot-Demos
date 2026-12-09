# How we built the Condense parametric trigger demo

This is the full build record for the parametric weather trigger demo: what it does, how each part works, how it was set up in Condense, what went wrong along the way, and how to run and change it. It is written for the Zeliot team and for anyone who picks this demo up next.

**Live demo:** https://app.condense.io/43b4e317-cba4-4740-8e48-48129f09eca3/
**Recorded storm replay:** same link with `?replay` on the end
**Raw decision feed (JSON):** same link with `feed` on the end

---

## 1. What the demo does

Parametric insurance pays when a measured event crosses an agreed threshold, not after an adjuster visits. The hard part is proving, in real time, that the right event happened at the right place. That takes more than one data source, lined up by location and time.

This demo does that live, inside Condense:

1. **Two public feeds come in.** Airport weather stations (METAR) report wind, gusts, rain and temperature every few minutes. The National Weather Service publishes official warnings (high wind, flood, winter storm) with the counties or map polygons they cover.
2. **Condense joins them.** For every policy in a sample book of 101 policies, a transform asks two questions. Did a nearby station measure weather past the policy's threshold? Is a matching official warning in force over that location right now?
3. **A decision comes out.** Both yes: a `parametric.trigger` event with the payout and the full evidence. One yes: a `parametric.armed` event, meaning "watching, waiting on the other side." Bad data goes to a dead letter topic instead of breaking anything.
4. **Anyone can watch.** The same Condense app serves a live map page and a JSON feed through the Condense HTTPS ingress, so one link shows the whole thing.

On its first live run (Dec 9, 2026, 05:43 UTC) the pipeline fired two real triggers within seconds: the Livingston, MT airport (KLVM) recorded a 64 kt peak gust while NWS Billings had a High Wind Warning in force over the policy counties. Later that morning it fired three more in Cheyenne, WY (KCYS, 46 kt gusts plus an NWS Cheyenne High Wind Warning).

---

## 2. Architecture

```mermaid
flowchart LR
  subgraph Outside["Public data"]
    AW[aviationweather.gov<br/>METAR API]
    NWS[api.weather.gov<br/>active alerts]
  end
  subgraph Condense["Condense workspace: Parametric Triggers"]
    M[METAR Live<br/>input connector<br/>metar-source]
    N[NWS Alerts<br/>input connector<br/>nws-alerts-source]
    T1[(wx.metar.raw)]
    T2[(wx.alerts.raw)]
    P[Parametric Trigger<br/>transform<br/>parametric-trigger]
    T3[(parametric.triggers)]
    D[(wx.dlq)]
    H[HTTPS ingress<br/>/ = monitor page<br/>/feed = JSON]
  end
  AW --> M --> T1 --> P
  NWS --> N --> T2 --> P
  P --> T3
  P --> D
  P --> H
  H --> B[Browser: live map]
```

The design rule is that apps never call each other. They only read and write Kafka topics. That is what lets a third or fourth source (river gauges, earthquake ShakeMaps, a client's own sensors) be added later without touching the existing apps, and it means every reading and every decision is kept on a topic and can be audited or replayed.

| App (folder) | Condense type | Reads | Writes | Size |
|---|---|---|---|---|
| `metar-source` | Input connector | aviationweather.gov, 49 stations | `wx.metar.raw` | about 45 lines |
| `nws-alerts-source` | Input connector | api.weather.gov active alerts | `wx.alerts.raw` | about 45 lines |
| `parametric-trigger` | Transform, HTTPS on 8080 | both topics above | `parametric.triggers`, `wx.dlq` | about 120 lines |

All three are Node.js 20 apps using `kafkajs` 2.2.4. Each folder has its own `Dockerfile` and `package.json`, and a shared `kafka.js` helper that builds the Kafka client config from ENV settings.

---

## 3. The apps in detail

### 3.1 metar-source (input connector)

- Polls `https://aviationweather.gov/api/data/metar?ids=<stations>&format=json&hours=2` every `POLL_SECONDS` (60).
- The station list covers the areas where the sample policies sit: Montana, Wyoming, Washington, Oregon, California, Florida, Arizona, Alabama, Mississippi, Hawaii, South Dakota. Override with `METAR_STATIONS`.
- Remembers which `station|observation time` pairs it already sent, so each reading is published once.
- Parses the peak wind remark (`PK WND dddff/hhmm`) out of the raw METAR text, because the strongest gust in an hour often only appears there.
- Publishes one JSON message per new reading, keyed by station ID:

```json
{ "source": "metar", "station": "KCYS", "name": "Cheyenne Rgnl, WY, US",
  "lat": 41.15, "lon": -104.81, "obs_time": "2026-12-09T15:53:00.000Z",
  "wind_kt": 30, "gust_kt": 46, "peak_wind_kt": 46, "temp_c": 1.7,
  "precip_in": 0, "raw": "METAR KCYS 091553Z 31030G46KT ..." }
```

### 3.2 nws-alerts-source (input connector)

- Polls `https://api.weather.gov/alerts/active` every `POLL_SECONDS`.
- Publishes new or updated alerts only (tracked by alert ID and update time).
- Pulls out the county FIPS codes from the SAME geocodes and keeps the storm polygon when the warning has one.
- Optional `EVENT_FILTER` (comma list of event names) to narrow what gets published.

```json
{ "source": "nws", "id": "urn:oid:2.49.0.1.840.0....", "event": "High Wind Warning",
  "severity": "Severe", "office": "NWS Cheyenne WY",
  "effective": "...", "onset": "...", "ends": "2026-12-09T20:00:00-07:00",
  "county_fips": ["56021"], "polygon": null }
```

### 3.3 parametric-trigger (transform)

This is where the business logic lives.

**The policy book.** `policies.json` holds 101 sample policies (generated, not real) and a table of 49 stations. Each policy has a location, a product (wind, flood or freeze), a dollar limit, its county, and the nearest station with its distance. Policies more than `MAX_STATION_KM` (50) from a station are left out.

**The trigger rules.**

| Product | Station side | Warning side | Payout |
|---|---|---|---|
| Wind | Highest of wind, gust and peak wind | High Wind, Wind Advisory, Extreme Wind, Tornado, Severe Thunderstorm, Hurricane, Tropical Storm | 40 kt = 50%, 45 kt = 75%, 50 kt = 100% |
| Flood | Rain over the last 6 hours | Flood Warning, Flash Flood | 0.25 in = 50%, 0.75 in = 100% |
| Freeze | Two readings in a row at or below -15 °C | Winter, Freeze, Cold, Ice Storm, Blizzard, Wind Chill | 100% |

**The join.** A warning covers a policy when the policy's point sits inside the warning polygon, or, when the warning has no polygon, the policy's county is in the warning's county list. The reading's time must fall inside the warning's window, widened by `JOIN_WINDOW_MIN` (60) on both sides.

**The decision.** Every new reading re-checks the policies tied to that station. Every new alert re-checks every station's latest reading, so it does not matter which side arrives first.

- Both sides met: `parametric.trigger` with tier, limit, payout and evidence. A later, stronger reading upgrades the tier and is marked `upgraded: true`.
- One side met: `parametric.armed` with `waiting_on: "station"` or `"nws_alert"`.
- A reading with no wind and no temperature, an alert with no event or end time, unreadable JSON, or an unknown source goes to `wx.dlq` with a reason.

```json
{ "type": "parametric.trigger", "policy": "PAR-4247", "insured": "Harbor Solar farm",
  "product": "wind", "point": [-104.593, 41.1573], "county_fips": "56021",
  "station": { "id": "KCYS", "distance_km": 18, "obs_time": "...", "metric": 46, "unit": "kt", "raw": "METAR KCYS ..." },
  "nws_alert": { "id": "urn:oid:...", "event": "High Wind Warning", "office": "NWS Cheyenne WY", "match": "county 56021", "ends": "..." },
  "tier_pct": 75, "limit_usd": 100000, "payout_usd": 75000, "upgraded": false,
  "decided_at": "2026-12-09T15:59:17.545Z" }
```

**State and restarts.** Station history and active alerts are kept in memory. Each start uses a fresh consumer group (`parametric-trigger-<timestamp>`) so the app re-reads both topics from the start of retention and rebuilds its state. Without that, a restart would leave it with no active alerts, because the alerts connector only publishes new or updated warnings. Set `GROUP_ID` to pin a fixed group if needed.

**The web side.** The app also runs a small HTTP server on 8080, which Condense exposes through its HTTPS ingress:

- `/` serves the Trigger Monitor page (`monitor.html.gz`, sent gzipped).
- `/feed` returns JSON: running stats, each policy's state and tier, and the last 300 events.
- `/health` returns `{"ok":true}`.

### 3.4 The Trigger Monitor page

`monitor/param.html` is the source. `monitor/build.py` inlines the US county map (us-atlas), a recorded weather snapshot and a METAR snapshot, and writes two files: a standalone page and the gzipped copy the Condense app serves.

When it loads, the page starts a replay of the recorded snapshot, then tries the Condense feed. If the feed answers, it stops the replay and switches to **Live from Condense**: it maps each policy's state, adds new events to the trigger stream, and refreshes every 15 seconds. Served from Condense, it reads the feed from its own address. Opened anywhere else, it uses the full feed URL.

`?replay` forces the recorded storm. The page shows a "Watch the recorded storm" link when live, and "Back to live view" when replaying, so there is always something to see on a calm day.

---

## 4. Setting it up in Condense

### 4.1 Environment

- Condense v3.0 Core at app.condense.io, Sandbox environment (Hobby plan).
- Workspace: **Parametric Triggers**.
- Kafka broker: provided by Zeliot. The broker address, username and password are entered in each connector's deploy form and are not stored in this repo. Ask the Zeliot team for access.

### 4.2 Creating the code workspace

1. **Applications > Create Application**, name it, pick JavaScript. Condense opens a full VS Code editor (code-server) in the browser, backed by its own container.
2. The Hobby plan allows **one draft code workspace at a time** ("Your resource limit has been reached" on a second one). So all three apps share one draft. Its name in Condense is `metar-source`, for historical reasons. Copies of each app live under `apps/metar`, `apps/nws` and `apps/trigger`, and the app being published sits at the workspace root.
3. Open a terminal with **F1 > Terminal: Create New Terminal**.

### 4.3 Settings (ENV fields)

Condense does **not** inject Kafka connection settings into custom apps. Our first build crashed trying to reach `localhost:9092`. The fix is to declare the connection as ENV fields so they appear on the deploy form:

| Field | Used by | Notes |
|---|---|---|
| `KAFKA_BROKERS` | all | host:port, comma separated |
| `KAFKA_USERNAME` | all | SASL user |
| `KAFKA_PASSWORD` | all | Password type, so it is masked |
| `KAFKA_SASL_MECHANISM` | all | `scram-sha-512` |
| `OUTPUT_TOPIC` | all | `wx.metar.raw`, `wx.alerts.raw`, `parametric.triggers` |
| `POLL_SECONDS` | sources | 60 |
| `METAR_TOPIC`, `ALERT_TOPIC` | trigger | input topics |
| `DLQ_TOPIC` | trigger | `wx.dlq` |
| `MAX_STATION_KM` | trigger | 50 |
| HTTPS Port Number | trigger | 8080, shown once **Expose HTTPs Server** is on |

Set them under **Edit ENVs** in the editor's left panel. Changing a field's type clears its default value, so set the type first and the default second.

### 4.4 Publishing and deploying

1. Copy the app's files to the workspace root.
2. **Publish Application**. If Condense says "Multiple repos detected", pick `/home/condense/workspace`. If it warns that version control is not connected, choose **Yes, Proceed**.
3. **Create New** for a new app, or **Update Existing** for a new version of one. The description is limited to about 98 characters.
4. Condense builds the Docker image in about a minute and a half, then opens a deploy form.
5. For a new connector: fill in the form, type the Kafka password, and deploy.
6. For a new version of a running connector: on the pipeline, click the connector, **Edit**, pick the new version from the **Version** dropdown, and **Save**. This keeps the password, the settings and the ingress URL.

### 4.5 Resources

Give the Parametric Trigger connector at least **0.5 CPU (500) and 256 MB**. At the default 0.05 CPU it took so long catching up on topic history after a restart that the web page timed out. At 0.5 CPU it catches up in about a second. The two input connectors are fine on the defaults.

---

## 5. How code gets into Condense now: Git

The first build was done by typing every file into the Condense terminal line by line, because the browser could not download files into the code workspace, and checking each one with a `sha256sum` fingerprint. The 28 KB policy file had to be gzipped and base64 encoded into 84 lines first. It worked, but it was slow.

Now the code lives in this public repo, and an update is a `git clone` and a copy, run in the Condense terminal:

```bash
cd /home/condense/workspace
rm -rf /tmp/zd && git clone -q --depth 1 https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
cp -r /tmp/zd/parametric-demo/parametric-trigger/. ./            # the app being published
cp -r /tmp/zd/parametric-demo/parametric-trigger/. apps/trigger/ # keep the shared copy current
sha256sum index.js                                               # compare with the repo
```

Then follow section 4.4. The code workspace container restarts between sessions, so clone again each time rather than relying on `/tmp`.

**Workflow for a change:**

1. Edit the code in this repo and bump `version` in that app's `package.json`.
2. If you changed the monitor page, run `python3 parametric-demo/monitor/build.py`.
3. Commit and push.
4. In Condense: clone, copy, publish as a new version, then switch the connector to that version.
5. Rolling back is the same Version dropdown, set to the earlier version.

---

## 6. Version history

| App | Version | Change |
|---|---|---|
| metar-source | 1.0.0 | First build. Crashed on startup: no Kafka settings. Deleted. |
| metar-source | 1.0.1 | Kafka settings as ENV fields. Running as METAR Live. |
| nws-alerts-source | 1.0.0 | Running as NWS Alerts. |
| parametric-trigger | 1.0.0 | First live run, Dec 9 05:43 UTC. JSON feed on 8080. |
| parametric-trigger | 1.0.1 | Serves the Trigger Monitor page at `/`. Shipped from Git. |
| parametric-trigger | 1.0.2 | Fresh consumer group per start, so state rebuilds after a restart. |
| parametric-trigger | 1.0.3 | Map data inlined in the served page, so it no longer waits on a CDN download. |

---

## 7. Problems we hit and what fixed them

| Problem | What we saw | Fix |
|---|---|---|
| Condense does not pass Kafka settings to custom apps | First METAR app crashed reaching `localhost:9092` | Kafka connection declared as ENV fields, filled at deploy |
| No screen in the Sandbox to create Kafka users | No way to get credentials ourselves | Zeliot provided a broker user |
| One draft code workspace per plan | "Your resource limit has been reached" | One shared workspace with all apps under `apps/` |
| Browser could not download files into the editor | Download blocked | Typed files through the terminal, then moved to Git |
| The editor auto-indents typed code | Code got mangled | Typed into the terminal with heredocs instead |
| 28 KB policy file too long to type | Slow and error prone | gzip plus base64 in 84 lines, unpacked in Condense; now Git |
| Changing an ENV field type clears its default | Defaults went blank | Set the type first, then the default |
| Publish name field appends instead of replacing | Names like `metar-sourcenws-alerts-source` | Select all and delete before typing |
| Restart lost all active alerts | Live page showed 0 readings, 0 alerts | Fresh consumer group per start (1.0.2) |
| 0.05 CPU too small | Page stuck loading after a restart | 0.5 CPU and 256 MB on the trigger connector |
| Blocking map download in the page | Page waited on a CDN before drawing | Map data inlined (1.0.3) |

---

## 8. Running the demo

**Before a call (5 minutes)**

1. Open the live link. Wait a few seconds for the badge to read **Live from Condense**.
2. In Condense, open **Parametric Triggers > Pipelines**. All three connectors should show green.
3. Peek at the Parametric Trigger logs: click the connector, **Logs**, set the line count to 60, press play. Lines starting with `TRIGGER` are real payout decisions.

**The walkthrough (about 8 minutes)**

1. **The problem.** Parametric pays on a measured event. The hard part is proving the right event happened at the right place, in real time, from more than one source.
2. **The pipeline in Condense.** Two connectors pull public data every minute, one transform joins them, and every step in between is a Kafka topic you can audit.
3. **The map.** Red rings are triggered policies. Click one: both conditions, the raw METAR text, the warning ID, the distance, the payout. That record is what goes to claims.
4. **Armed policies.** Yellow rings have one side met. A strong gust with no warning does not pay. A warning with calm wind does not pay. Both, and it pays in seconds.
5. **Land it.** The customer's team writes the trigger rules. Condense runs everything else.

**If the weather is quiet,** use "Watch the recorded storm" and the armed list. The pipeline is still watching every policy.

**If a connector is red,** open its logs. A crash usually means the Kafka password changed. Click **Edit**, retype it, save.

---

## 9. Known limits and next steps

**Demo shortcuts, not production choices:**

- The policy book is sample data.
- The broker connection is SASL over plaintext, with one shared user.
- State is in memory and rebuilt from topic history on start. Replaying history can re-emit earlier decisions to `parametric.triggers`, which a downstream consumer should de-duplicate by policy and alert ID.
- Each start leaves behind a consumer group on the broker.
- The feed and page are public and unauthenticated. Everything on them is sample policies plus public weather data.
- Single replica.

**Toward a pilot:**

1. Load a slice of a carrier's real parametric book in place of `policies.json`.
2. Calibrate thresholds, distance limits and join windows against past events with the carrier's data team.
3. Add an output connector that sends `parametric.triggers` to a claims or agent-facing system.
4. Add sources the carrier prices on, such as USGS river gauges or ShakeMap.
5. Harden it: TLS and per-app credentials on Kafka, persisted state, more replicas, and access control on the feed.
