# Portfolio Risk Radar on Condense

Live hazards against a sample insurance book of business, running as a Condense pipeline.

Live demo: https://app.condense.io/3eb48129-ce3e-4a69-add4-731c58f5ff42/ (JSON at /feed, `?replay` for the recorded snapshot)

## Pipeline

```mermaid
flowchart LR
  NWS[NWS Alerts connector<br/>shared with the parametric demo] -->|wx.alerts.raw| RR
  Q[usgs-quakes-source] -->|hz.quakes.raw| RR
  F[nifc-fires-source] -->|hz.fires.raw| RR
  RR[risk-radar<br/>join, score, route] -->|risk.exposures| OUT[(exposure events)]
  RR -->|risk.dlq| DLQ[(bad records)]
  RR -->|HTTPS :8080| WEB[Radar page at / and JSON at /feed]
```

| App | Type | Reads | Writes |
| --- | --- | --- | --- |
| usgs-quakes-source | Input | USGS M2.5+ past-week feed, every 5 min | `hz.quakes.raw` (new or updated only) |
| nifc-fires-source | Input | NIFC WFIGS current incidents (50+ acres), every 5 min | `hz.fires.raw` (new, or size or containment changed) |
| risk-radar | Transform | `wx.alerts.raw`, `hz.quakes.raw`, `hz.fires.raw` | `risk.exposures` (a policy's score or routing changed), `risk.dlq` |

risk-radar keeps current alerts, fires and quakes in memory (rebuilt from topic history on each start), scores all 612 sample policies, and publishes only the changes. Scores route to Underwriting (25+), Policyholder alerts (40+), and Claims plus the Cat desk (60+).

## ENV (both apps)

`KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM`, `OUTPUT_TOPIC`. The two sources also take `POLL_SECONDS` (default 300).

## Build the page

```
python3 risk-radar-demo/radar/build.py
```

`radar/make_portfolio.js` regenerates `risk-radar/portfolio.json` (policies with county FIPS and FEMA flood zone) if the portfolio changes. The policies, names and values are generated for the demo and are not real insureds.
