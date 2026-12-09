# Condense parametric trigger demo

**Live demo:** https://app.condense.io/43b4e317-cba4-4740-8e48-48129f09eca3/ (add `?replay` for the recorded storm)

**Full build record:** [docs/HOW-WE-BUILT-IT.md](docs/HOW-WE-BUILT-IT.md)

A real-time parametric insurance pipeline that runs on Zeliot Condense. It joins live METAR weather station readings with NWS alerts on location and time, checks a sample policy book, and publishes payout decisions with full evidence.

## Apps

| Folder | Condense type | Reads | Writes |
|---|---|---|---|
| `metar-source` | Input connector | aviationweather.gov METAR API | `wx.metar.raw` |
| `nws-alerts-source` | Input connector | api.weather.gov active alerts | `wx.alerts.raw` |
| `parametric-trigger` | Transform (HTTPS on 8080) | both topics above | `parametric.triggers`, `wx.dlq` |

Each folder is a self-contained Node 20 app (kafkajs) with its own Dockerfile.

`parametric-trigger` also serves the Trigger Monitor page at `/` and the JSON decision feed at `/feed` through the Condense ingress, so one link shows the live demo.

## Settings (ENV, filled in at deploy)

`KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM` (default scram-sha-512), `OUTPUT_TOPIC`, `POLL_SECONDS`.

No credentials are stored in this repo. They are entered in the Condense deploy form.

## Updating an app in Condense

In the Condense code workspace terminal:

```
git clone https://github.com/samcavaliere/Zeliot-Demos /tmp/zd   # first time
cd /tmp/zd && git pull                                                 # after that
cp -r /tmp/zd/parametric-demo/parametric-trigger/. ~/   # or whichever app, into the workspace root
```

Then Publish Application > Update Existing > pick the app > new version, and deploy.

## Monitor page

`monitor/param.html` is the source. `monitor/build.py` rebuilds the standalone page and its gzipped copy that the Condense app serves:

```
python3 parametric-demo/monitor/build.py
```

Add `?replay` to the page address to watch the recorded storm instead of live decisions.

Sample policies and payouts are generated demo data. Weather data is live and public.
