# Corridor Disruption Radar: build spec

Everything Claude Code needs to build the apps. Every feed URL here was tested live in December 2026 and needs no key.

## Environment variables (every app)

| Name | Meaning | Default |
| --- | --- | --- |
| `KAFKA_BROKERS` | comma list of bootstrap servers | `localhost:9092` |
| `KAFKA_USERNAME` | SASL user | none (no SASL) |
| `KAFKA_PASSWORD` | SASL password, Password type in Condense | none |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` or `scram-sha-256` | `scram-sha-512` |
| `KAFKA_SSL` | `true` to use TLS | `false` |
| `OUTPUT_TOPIC` | topic the app writes | per app, below |
| `POLL_SECONDS` | poll interval | per app, below |
| `HTTP_PORT` | health server port | `8080` |
| `CORRIDORS_URL` | corridors file | raw GitHub URL of `transport-radar/corridors.json` on `main` |
| `DRY_RUN` | `true` prints messages instead of producing | `false` |

Condense does not inject Kafka settings into custom apps, so each app must declare these fields. Accept the
aliases `KAFKA_BOOTSTRAP_SERVER_URL`, `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` too
(see `risk-radar-demo/risk-radar/kafka.js` for a working version to copy). Send the header
`User-Agent: condense-transport-radar-demo` on every HTTP call.

## Common message fields

Every message is JSON with `source`, `id` (also the Kafka key), `lat`, `lon`, `observed_at`, `ingested_at` (ISO UTC).

## Topics and connectors

| Topic | Written by | Poll | One message is |
| --- | --- | --- | --- |
| `wx.alerts.raw` | existing NWS Alerts connector | 60 s | one NWS alert, with `county_fips` and `polygon` |
| `wx.alerts.na` | `na-alerts-source` | 300 s | one Environment Canada or SMN alert, with `polygon` |
| `tr.metar.raw` | `metar-source` | 120 s | one airport weather observation |
| `tr.air.status` | `faa-airport-status-source` | 120 s | one airport's FAA program state |
| `tr.rail.trains` | `rail-trains-source` | 180 s | one Amtrak or VIA train |
| `tr.road.events` | `road-events-source` | 300 s | one active lane closure |
| `tr.air.traffic` | `opensky-aircraft-source` (optional) | 900 s | aircraft count near one airport |
| `tr.corridor.scores` | `corridor-radar` | on change | one corridor whose score or level changed |
| `tr.dlq` | `corridor-radar` | as needed | one record it could not parse |

### metar-source
Every ICAO code in `corridors.json` `airports`. GET `https://aviationweather.gov/api/data/metar?format=json&hours=2&ids=<comma list>`.
Skip station plus obsTime already sent. Message:
`{source:"metar", id:icaoId, station, name, lat, lon, observed_at, flight_category:fltCat, visibility_sm:visib, wind_kt:wspd, gust_kt:wgst, ceiling_ft (lowest BKN or OVC base), wx:wxString, raw:rawOb, ingested_at}`.

### faa-airport-status-source
GET `https://nasstatus.faa.gov/api/airport-status-information` (XML). Parse by Delay_type Name:
Ground Stop Programs (ARPT, Reason, End_Time), Ground Delay Programs (ARPT, Reason, Avg, Max),
General Arrival/Departure Delay Info (ARPT, Reason, Arrival_Departure Type, Min, Max, Trend),
Airport Closures (ARPT, Reason, Start, Reopen; ignore reasons containing "CLSD TO").
Prefix K to ARPT. Parse "16 minutes" and "1 hour 5 minutes" to minutes. Publish only on change; when an airport
drops off, publish it once with `status:"normal"` and the fields cleared. Message:
`{source:"faa", id:airport, airport, lat, lon, status:"ground_stop|ground_delay|delay|closed|normal", ground_stop, ground_delay_avg_min, ground_delay_max_min, delay_type, delay_min, delay_max, trend, closed, reasons[], observed_at, ingested_at}`.
Airports not in `corridors.json` still publish, with `lat` and `lon` null.

### rail-trains-source
Amtrak: GET `https://api-v3.amtraker.com/v3/trains` (object keyed by train number, each an array). Keep `trainState` Active,
`provider` Amtrak. Minutes late: last station with status Departed, `dep - schDep`; else first station `arr - schArr`; never below 0.
VIA Rail: GET `https://tsimobile.viarail.ca/data/allData.json` (keyed like `"66 (12-12)"`). Keep `departed` true, `arrived` false,
with a lat. Minutes late = `diffMin` of the last `times` entry whose `eta` is `"ARR"`.
Publish when new, minutes late moved 5 or more, or moved 10 km. Message:
`{source:"amtrak"|"via", id, train, route, lat, lon, minutes_late, observed_at, ingested_at}`; when a train disappears, `{source, id, status:"ended"}` once.
Both feeds are unofficial: warn and continue on failure.

### road-events-source
WZDx GeoJSON feeds (`FEED_LIST`, name=url pairs):
iowa `https://iowa-atms.cloud-q-free.com/api/rest/dataprism/wzdx/wzdxfeed`,
minnesota `https://mn.carsprogram.org/carsapi_v1/api/wzdx`,
maryland `https://filter.ritis.org/wzdx_v4.1/mdot.geojson`,
washington `https://wzdx.wsdot.wa.gov/api/v4/WorkZoneFeed`,
kentucky `https://storage.googleapis.com/kytc-its-2020-openrecords/public/feeds/WZDx/kytc_wzdx_v4.1.geojson`,
newjersey `https://smartworkzones.njit.edu/nj/wzdx`,
kansas `https://ks.carsprogram.org/carsapi_v1/api/wzdx`,
indiana `https://in.carsprogram.org/carsapi_v1/api/wzdx`,
florida `https://api.depot.fdot.gov/wzdx-latest`,
newengland `https://api.dx.ne-compass.com/wzdx-latest/`.
Keep events active now with `vehicle_impact` all-lanes-closed or some-lanes-closed (look in `properties` and `properties.core_details`).
Open511 (`OPEN511_LIST`): drivebc `https://api.open511.gov.bc.ca/events?format=json&status=ACTIVE&limit=500`;
impact all-lanes-closed when any `roads[].state` is CLOSED, some-lanes-closed when it mentions SOME, SINGLE or ALTERNATING, else skip.
Midpoint of the geometry as lat and lon. 20 s timeout per feed, one failing feed never stops the rest. Message:
`{source:"wzdx"|"drivebc", id:feed+":"+feature id, feed, road, direction, impact, interstate, description, start_date, end_date, lat, lon, observed_at, ingested_at}`.
`interstate` is true when the road matches `^I[- ]?\d` or is "Highway 1" or "Hwy 401". When an event ends, publish `status:"cleared"` once.

### na-alerts-source
Environment Canada: GET `https://api.weather.gc.ca/collections/weather-alerts/items?f=json&limit=500`. Skip `status_en` ended or past `event_end_datetime`.
Mexico SMN: Atom feed `https://smn.conagua.gob.mx/tools/PHP/feedsmn/cap.php`; fetch each new CAP file; read event, headline, expires and each `area/polygon` ("lat,lon" pairs, lat first). Skip expired.
Message: `{source:"ec"|"smn", id, event, office, polygon:[[lon,lat],...] (largest ring, at most 40 points), ends, county_fips:[], lat, lon, observed_at, ingested_at}`;
when an alert ends, publish it once with `message_type:"Cancel"`.

### opensky-aircraft-source (optional)
GET `https://opensky-network.org/api/states/all?lamin=14&lomin=-135&lamax=60&lomax=-52` every 900 s (anonymous budget).
Per corridor airport, count aircraft within 40 km, airborne, below 3000 m. Back off to 30 min on HTTP 429.
Message: `{source:"opensky", id:airport, airport, lat, lon, low_aircraft, observed_at, ingested_at}`.

## corridor-radar (the transform)

Subscribe to `wx.alerts.raw, wx.alerts.na, tr.metar.raw, tr.air.status, tr.rail.trains, tr.road.events, tr.air.traffic`
(`INPUT_TOPICS`). Fresh consumer group per start (`corridor-radar-<timestamp>`), but only replay the last `REPLAY_HOURS`
(default 6) of each topic: seek each partition to the offset for that time. A full-history replay crash-looped the Risk Radar
demo, so cap memory (`--max-old-space-size=160`) and keep state in bounded maps.

Corridors come from `CORRIDORS_URL`. A point is inside a corridor when its distance to the centerline polyline is at most
`buffer_km` (equirectangular approximation). `tx-triangle` also counts points inside its closed centerline. `chi-hub` is a circle.

Score every corridor 30 s after new data and at least once a minute. These are the same rules `page/score.py` uses:
copy them from there and make the two agree on `page/data/compact.json`.

- Weather, cap 35. An alert counts when its `county_fips` overlaps the corridor's, or its polygon has a point inside the corridor,
  or a centerline point is inside its polygon. Weights: Blizzard, Ice Storm, Hurricane Warning 35; Tornado Warning 30; Winter Storm,
  Tropical Storm, Lake Effect Snow Warning 25; Flash Flood, Dust Storm Warning 20; Flood, High Wind Warning 15; Severe Thunderstorm
  Warning, Freezing Rain Advisory 12; Freezing Fog, Dense Fog, Winter Weather Advisory 10; Winter Storm Watch, Extreme Cold Warning 8;
  Wind Advisory 5. Canada: blizzard, freezing rain warning 35; snowfall, snow squall, winter storm warning 25; rainfall, wind warning 15;
  fog advisory 10; winter storm, snow squall watch and extreme cold warning 8. SMN "Aviso de Lluvias" 15, other SMN 10. Anything else 2.
  Score = highest weight + 25% of the rest.
- Air, cap 30. Per corridor airport from FAA: `status` ground_stop 12; `ground_delay_avg_min` present: 8 + avg/15; `closed` 10;
  `delay_max`: delay_max/15 (max 6). Read these fields, not booleans named `ground_delay` or `delay`, which the connector does not send.
  From METAR: LIFR 4, IFR 2, wx containing FZRA, FZDZ, +SN, BLSN or TS 3, gust over 35 kt 2.
- Rail, cap 20. Trains inside the corridor: average minutes_late / 3, plus 3 per train 60+ minutes late.
- Highway, cap 15. Events inside: all-lanes-closed 5, some-lanes-closed 1.5, times 1.5 when interstate.
- Compound: 3 or more modes above zero adds 10.
- Score capped at 100, rounded. Levels: Normal under 25, Watch 25 to 49, Disrupted 50 to 74, Severe 75+.
- Drivers: the top 5 events behind the score, `{mode, label, points, lat, lon}`.

Publish to `tr.corridor.scores` (key = corridor id) when the score moves by 3 or more or the level changes:
`{type:"corridor.score", corridor, name, score, previous_score, level, compound, modes:{weather, air, rail, highway}, drivers, decided_at}`.

### HTTP (Access-Control-Allow-Origin *)

- `GET /health` -> `{ok:true, started, last_scored, counts}`.
- `GET /feed` (ignore the query string, `Cache-Control: no-store`):

```
{
  taken, // now, ISO
  stats: { started, last_scored, scores_out,
           events_in: {nws, ec, smn, metar, faa, amtrak, via, wzdx, drivebc, opensky},  // +1 per message read, by source field
           last_seen: {same keys} },                                                   // ISO time of the last message per source
  corridors: [{id, name, score, level, compound, modes, drivers, boundary, airports}],  // boundary straight from corridors.json
  alerts:    [{source, event, county_fips, polygon, ends, office}],
  airports:  [{id, name, lat, lon, status, flight_category, delay_max, delay_avg, trend, wx, gust_kt, reasons, corridors}], // every corridors.json airport
  trains:    [{id, source, train, route, lat, lon, minutes_late, corridor}],
  roads:     [{id, source, road, impact, interstate, lat, lon, description, corridor}],  // only events inside a corridor
  traffic:   [{airport, low_aircraft}]
}
```
`corridor` on trains and roads is the name of the first corridor containing the point, or null.

- Any other GET returns `page/corridor-radar.html.gz` with `Content-Type: text/html; charset=utf-8` and `Content-Encoding: gzip`.
  Copy the file into the app folder at build time (`npm run sync-page`) so the Docker build includes it.
