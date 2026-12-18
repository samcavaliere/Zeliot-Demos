# Deploying the Corridor Disruption Radar into Condense

This file is the runbook for getting the seven apps into Condense. It is written to be pasted into
Claude Desktop (with its browser or computer control turned on) so Claude Desktop does the clicking
while you watch and type the Kafka password. You can also follow it by hand.

Claude Code (the build side) cannot reach the Condense website. It can check the finished pipeline from outside,
see "After the last deploy" at the bottom.

## Before you start (you)

1. Merge every pull request for the build (phases 1 to 7), then `git switch main && git pull`.
   Check on GitHub that `transport-radar/apps/` on `main` has: `metar-source`, `faa-airport-status-source`,
   `rail-trains-source`, `road-events-source`, `na-alerts-source`, `opensky-aircraft-source`, `corridor-radar`.
2. Open Condense in the browser Claude Desktop will use and **sign in yourself**. Leave it on the
   workspace named **Weather and Transportation**.
3. Have the Kafka password ready. Claude will never ask you to paste it into the chat. You type it into the Deploy form.
4. Settings to read from an app that already runs in the same workspace (for example the NWS Alerts connector):
   the broker address, the username, the SASL mechanism and whether SSL is on. Claude reads these from that
   app's configuration screen. They are not stored in this repo because the repo is public.
5. In Claude Desktop, turn on the browser or computer control feature, then start a new chat and paste the block below.

## Paste this into Claude Desktop

````text
You are helping me deploy seven small apps into Zeliot Condense, one at a time. I will watch and type the Kafka
password myself. Work in the browser tab where I am already signed in to Condense, in the workspace "Weather and
Transportation". The apps' code is in the public GitHub repo samcavaliere/Zeliot-Demos, folder transport-radar/apps.
The steps below are the plan. Condense's buttons may be labelled a little differently from what I describe. If you
cannot find something, tell me what you see on screen and ask, do not guess.

RULES
1. Never type, read, copy or ask me for the Kafka password. At each Deploy form, fill every other field, then stop
   and say "Ready for the password on <app name>". I will type it and tell you. Only then press Deploy.
2. Touch only the seven apps named below. Do not edit, restart, stop or delete anything else in any workspace.
   In particular leave alone the NWS Alerts connector, the Risk Radar, and the parametric demo apps.
   You may open an existing app's configuration to read its broker, username, SASL mechanism and SSL setting.
3. Do not delete topics or apps. Do not change billing, members or settings.
4. Do one app at a time, in the order below. Finish its checks before starting the next.
5. After each app, send me one short line: the app name, the version you published, and what its first log lines said.
6. If a build fails, a log shows errors, or a field is unclear, stop and show me the exact message.

STEP 0. FIND THE SHARED KAFKA SETTINGS
Open the configuration of the NWS Alerts connector (it already runs). Note, for use in every form below:
the broker address(es), the username, the SASL mechanism, and whether SSL/TLS is on. Tell me what you found
(everything except the password) and wait for me to confirm before continuing.

STEP 1. TOPICS
Look at the Topics screen of the workspace. These topics must exist:
  wx.alerts.raw (already there), wx.alerts.na, tr.metar.raw, tr.air.status, tr.rail.trains, tr.road.events,
  tr.air.traffic, tr.corridor.scores, tr.dlq
Create any that are missing, one partition each (three for tr.road.events if it asks), default retention.
If Condense creates topics automatically when an app first writes to them, say so and skip this step.
Tell me which you created.

STEP 2. THE SEVEN APPS, IN THIS ORDER
  1 metar-source
  2 faa-airport-status-source
  3 rail-trains-source
  4 road-events-source
  5 na-alerts-source
  6 opensky-aircraft-source
  7 corridor-radar   (always last)

FOR EACH APP, DO THIS
a. Go to Applications. If an app with this name already exists (metar-source may), open it and use Update Existing
   later. If not, choose Create, type Node, and name it exactly as above.
b. Open the app's code editor (VS Code in the browser). Press F1, choose "Terminal: Create New Terminal".
   Before running anything, confirm the editor you are in belongs to THIS app, because the second command empties
   its workspace folder. Then run these two commands, replacing <app> with the app's name:
     git clone --depth 1 https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
     rm -rf /home/condense/workspace/* && cp -r /tmp/zd/transport-radar/apps/<app>/. /home/condense/workspace/
   (If /tmp/zd already exists from an earlier clone, run "rm -rf /tmp/zd" first.)
   Check the workspace folder now contains Dockerfile, package.json and index.js.
c. Publish Application. Choose Create New for a first publish, or Update Existing with a higher version number for
   an existing app. Use version 1.0.0 for new apps. For metar-source, if it exists, pick the next version up from
   the latest one shown. The build takes about 1.5 minutes. Wait for it to finish. If it fails, stop and show me the log.
d. Open the Deploy form for the new version and set the fields from the table for this app (below).
   Leave any field I do not list empty. Never set DRY_RUN or REPLAY_FILE.
e. Stop and say "Ready for the password on <app>". When I say it is typed, press Deploy.
f. Open the app's Logs. Wait for the first poll (up to a few minutes, longer for opensky-aircraft-source and
   corridor-radar). Compare with "What good looks like" and report.

FIELDS FOR EVERY APP (same values in all seven forms)
  KAFKA_BROKERS         the broker address(es) from step 0
  KAFKA_USERNAME        the username from step 0
  KAFKA_PASSWORD        Password type. I type it. You never do.
  KAFKA_SASL_MECHANISM  the mechanism from step 0 (usually scram-sha-512)
  KAFKA_SSL             true or false, matching step 0
  HTTP_PORT             8080

FIELDS THAT DIFFER BY APP
  metar-source                  OUTPUT_TOPIC=tr.metar.raw      POLL_SECONDS=120
  faa-airport-status-source     OUTPUT_TOPIC=tr.air.status     POLL_SECONDS=120
  rail-trains-source            OUTPUT_TOPIC=tr.rail.trains    POLL_SECONDS=180
  road-events-source            OUTPUT_TOPIC=tr.road.events    POLL_SECONDS=300
  na-alerts-source              OUTPUT_TOPIC=wx.alerts.na      POLL_SECONDS=300
  opensky-aircraft-source       OUTPUT_TOPIC=tr.air.traffic    POLL_SECONDS=900
  corridor-radar                OUTPUT_TOPIC=tr.corridor.scores
                                DLQ_TOPIC=tr.dlq
                                REPLAY_HOURS=6
                                Resources: CPU 500m, RAM 256 MB
                                Ingress: turn HTTPS ingress ON, port 8080
                                (leave INPUT_TOPICS, GROUP_ID, CORRIDORS_URL empty)
  CORRIDORS_URL is optional on the connectors. Leave it empty.

WHAT GOOD LOOKS LIKE IN THE LOGS (numbers vary)
  metar-source              "poll: stations 121, rows read 250, new messages 250"
  faa-airport-status-source "poll: airports with programs 5, messages 5"
  rail-trains-source        "poll: amtrak 90, via 11, messages 101"
  road-events-source        "poll: iowa=54 minnesota=17 maryland=71 washington=0 kentucky=0 newjersey=0 kansas=93
                             indiana=117 florida=79 newengland=42 drivebc=11 | messages 484"
                             washington, kentucky and newjersey at 0 is normal.
                             If indiana says "failed", add FEED_TIMEOUT_SECONDS=40 and redeploy.
  na-alerts-source          "poll: ec 69 (ok), smn 2 (ok), messages 71"
  opensky-aircraft-source   "poll: aircraft 4000, airports 121, with low traffic 90"
  corridor-radar            "replaying the last 6 h; start offsets", then "replay caught up",
                             then "Scoring run complete: 15 corridors"
Harmless: kafkajs lines about "group coordinator is not available" at startup, and a TimeoutNegativeWarning.
Problems: "SASL authentication failed" means a wrong username, password or mechanism. "Connection error" or
"ECONNREFUSED" means a wrong broker address or SSL setting. "topics not found" from corridor-radar means a topic
is missing. Create it and restart corridor-radar. Tell me and wait.

STEP 3. FINISH
When corridor-radar is running, find its public HTTPS ingress URL and open it. Check that:
  - the map loads with a green LIVE badge (not RECORDED)
  - the source tiles show green dots with "last N min ago"
  - adding ?replay to the URL shows the recorded snapshot
Then give me the URL and a summary table of the seven apps, versions and status.
````

## What good looks like at the end

- The corridor-radar ingress URL opens the map with a green LIVE badge, and the events counter climbs between refreshes.
- All ten source tiles show a green dot. A tile stays grey only if its connector is not deployed.
- `?replay` on the same link shows the recorded snapshot.
- In Condense, the pipeline reads as connectors feeding one transform.

## After the last deploy (back in Claude Code)

Send Claude Code the ingress URL. It can read `/feed` and `/health` from outside Condense and check that every
source has reported recently, that all 15 corridors are scoring, and how many records went to the dead letter topic.
If something is off, paste the log lines and Claude Code will patch the app and open a pull request.

## Later changes

To ship a fix, merge the pull request, then repeat steps a to f for that one app with a higher version number.
Update `corridor-radar` last. If `tr.air.traffic` is created after `corridor-radar` was deployed, restart
`corridor-radar` once so it subscribes to the new topic.

## Notes on settings

- `REPLAY_HOURS` is how far back `corridor-radar` reads when it starts. The FAA and road connectors publish only
  when something changes, so after a restart anything older than this window and unchanged is not seen again until
  its connector restarts. If closures or airport programs look missing after a restart, raise it to 24 in steps.
- Condense does not inject Kafka settings into custom apps, which is why every form carries the Kafka fields.
- Nothing secret belongs in this repo. The Kafka password is typed into the Deploy form only.
