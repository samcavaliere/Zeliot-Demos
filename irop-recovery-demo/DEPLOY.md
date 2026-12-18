# Deploying the IROP Recovery demo into Condense

This file is the runbook for getting the two apps into Condense. It is written to be pasted into
Claude Desktop (with its browser or computer control turned on) so Claude Desktop does the clicking
while you watch and type the Kafka password. You can also follow it by hand.

Claude Code (the build side) cannot reach the Condense website. It can check the finished pipeline from
outside once you give it the ingress URL, see "After the last deploy" at the bottom.

## Before you start (you)

1. Merge the pull request for this folder, then `git switch main && git pull`. Check on GitHub that
   `irop-recovery-demo/apps/` on `main` has `irop-schedule-source` and `irop-recovery`.
2. Open Condense in the browser Claude Desktop will use and **sign in yourself**. Pick (or create) the
   workspace you want this demo in.
3. Have the Kafka password ready. Claude will never ask you to paste it into the chat. You type it into
   the Deploy form.
4. Settings to read from an app that already runs in the same workspace (for example the NWS Alerts
   connector, or any transport-radar app): the broker address, the username, the SASL mechanism and
   whether SSL is on. Claude reads these from that app's configuration screen. They are not stored in
   this repo because the repo is public.
5. In Claude Desktop, turn on the browser or computer control feature, then start a new chat and paste
   the block below.

## Paste this into Claude Desktop

````text
You are helping me deploy two small apps into Zeliot Condense, one at a time. I will watch and type the
Kafka password myself. Work in the browser tab where I am already signed in to Condense, in the
workspace I tell you. The apps' code is in the public GitHub repo samcavaliere/Zeliot-Demos, folder
irop-recovery-demo/apps. The steps below are the plan. Condense's buttons may be labelled a little
differently from what I describe. If you cannot find something, tell me what you see on screen and ask,
do not guess.

RULES
1. Never type, read, copy or ask me for the Kafka password. At each Deploy form, fill every other field,
   then stop and say "Ready for the password on <app name>". I will type it and tell you. Only then
   press Deploy.
2. Touch only the two apps named below. Do not edit, restart, stop or delete anything else in any
   workspace, including other demos already running there.
3. Do not delete topics or apps. Do not change billing, members or settings.
4. Do one app at a time, in the order below. Finish its checks before starting the next.
5. After each app, send me one short line: the app name, the version you published, and what its first
   log lines said.
6. If a build fails, a log shows errors, or a field is unclear, stop and show me the exact message.

STEP 0. FIND THE SHARED KAFKA SETTINGS
Open the configuration of an app that already runs in this workspace. Note, for use in every form
below: the broker address(es), the username, the SASL mechanism, and whether SSL/TLS is on. Tell me
what you found (everything except the password) and wait for me to confirm before continuing.

STEP 1. TOPICS
Look at the Topics screen of the workspace. These topics must exist:
  irop.schedule.baseline, irop.disruptions.raw, irop.recovery.plans, irop.dlq
Create any that are missing, one partition each, default retention.
If Condense creates topics automatically when an app first writes to them, say so and skip this step.
Tell me which you created.

STEP 2. THE TWO APPS, IN THIS ORDER
  1 irop-schedule-source
  2 irop-recovery   (always last, it reads the schedule topic)

FOR EACH APP, DO THIS
a. Go to Applications. Choose Create, type Node, and name it exactly as above.
b. Open the app's code editor (VS Code in the browser). Press F1, choose "Terminal: Create New Terminal".
   Before running anything, confirm the editor you are in belongs to THIS app, because the second
   command empties its workspace folder. Then run these two commands, replacing <app> with the app's
   name:
     git clone --depth 1 https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
     rm -rf /home/condense/workspace/* && cp -r /tmp/zd/irop-recovery-demo/apps/<app>/. /home/condense/workspace/
   (If /tmp/zd already exists from an earlier clone, run "rm -rf /tmp/zd" first.)
   Check the workspace folder now contains Dockerfile, package.json and index.js.
c. Publish Application. Choose Create New for a first publish. Use version 1.0.0. The build takes about
   a minute. Wait for it to finish. If it fails, stop and show me the log.
d. Open the Deploy form for the new version and set the fields from the table below. Leave any field I
   do not list empty. Never set DRY_RUN or REPLAY_FILE. For irop-recovery, turn HTTPS ingress ON, port
   8080, since this app serves the dashboard page.
e. Stop and say "Ready for the password on <app>". When I say it is typed, press Deploy.
f. Open the app's Logs. Wait for the first lines. Compare with "What good looks like" and report.

FIELDS FOR BOTH APPS (same values in both forms)
  KAFKA_BROKERS         the broker address(es) from step 0
  KAFKA_USERNAME        the username from step 0
  KAFKA_PASSWORD        Password type. I type it. You never do.
  KAFKA_SASL_MECHANISM  the mechanism from step 0 (usually scram-sha-512)
  KAFKA_SSL             true or false, matching step 0
  HTTP_PORT             8080
  SCHEDULE_TOPIC        irop.schedule.baseline
  DISRUPTIONS_TOPIC     irop.disruptions.raw

FIELDS THAT DIFFER BY APP
  irop-schedule-source   (no extra fields)
  irop-recovery          OUTPUT_TOPIC=irop.recovery.plans
                         DLQ_TOPIC=irop.dlq
                         Resources: CPU 500m, RAM 256 MB
                         Ingress: turn HTTPS ingress ON, port 8080

WHAT GOOD LOOKS LIKE IN THE LOGS (numbers are fixed, this is a synthetic demo network)
  irop-schedule-source   "published baseline schedule: 29 flights"
  irop-recovery          "consumer connected", then on each disruption:
                         "http disruption <flightId>: myopic feasible=false cost=..., rolling feasible=true cost=..."
Harmless: kafkajs lines about "group coordinator is not available" at startup.
Problems: "SASL authentication failed" means a wrong username, password or mechanism. "Connection error"
or "ECONNREFUSED" means a wrong broker address or SSL setting. Tell me and wait.

STEP 3. FINISH
When irop-recovery is running, find its public HTTPS ingress URL and open it. Check that:
  - the dashboard loads with the flight list on the left
  - selecting F401 and pressing Run Recovery fills in both panels (Myopic and Rolling)
  - the Myopic panel shows a red warning and the Rolling panel shows FEASIBLE
Then give me the URL and a summary table of the two apps, versions and status.
````

## What good looks like at the end

- The irop-recovery ingress URL opens the dashboard.
- Selecting F401 (grounding B1 for 4 hours) and running recovery shows Myopic flagged infeasible and
  Rolling feasible, with a visible cost premium on the Rolling side.
- The same pattern holds for F202 (A2) and for F202 plus F503 together.
- irop-schedule-source's logs show the baseline published once at startup.

## After the last deploy (back in Claude Code)

Send Claude Code the ingress URL. It can read `/health`, `/schedule` and `/feed` from outside Condense
and confirm the baseline is loaded and a disruption round trips correctly. If something is off, paste
the log lines and Claude Code will patch the app and open a pull request.

## Later changes

To ship a fix, merge the pull request, then repeat steps a to f for that one app with a higher version
number. Redeploy `irop-schedule-source` first if the schedule itself changed, then `irop-recovery`.

## Notes on settings

- Condense does not inject Kafka settings into custom apps, which is why every form carries the Kafka
  fields.
- Nothing secret belongs in this repo. The Kafka password is typed into the Deploy form only.
