# postgres_air to MongoDB transform for Condense

Reads the four Debezium topics (`flight`, `booking`, `booking_leg`, `passenger`) and writes
`bookings` (legs and passengers embedded) and `flights` straight to MongoDB. It creates its own indexes.
Rejected events go to `DLQ_TOPIC` with source topic, partition, offset, error and payload.

The same app serves the **migration dashboard** on port 8080: one page with a Migrate button, live metrics, Condense
status and a report on the source schema.

## Run in Condense
1. Open the app's editor. In a new terminal, check that it belongs to this app, then run:

       rm -rf /tmp/zd
       git clone -q --depth 1 -b pgair-dashboard-ready https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
       cp -r /tmp/zd/* /home/condense/workspace/ && ls -lh /home/condense/workspace/app-bin

   Branch `pgair-dashboard-ready` is this branch plus `app-bin`, the program built for Linux x86-64, because compiling
   inside Condense failed. To build it yourself: `CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o app-bin .`
2. Publish a new version. ENV fields are listed in `.env.example`. Condense does not inject Kafka settings itself.
   Mark `KAFKA_PASSWORD`, `MONGO_URI` and `DASHBOARD_PASSWORD` as passwords and type them only into the deploy form.
3. Turn on **Expose HTTPs Server**, port 8080, and deploy. The page is at the app's HTTPS URL.

## What Migrate does
1. Prepares: the forwarder on the source VM (branch `pgair-bridge`) polls `/api/request`, sees the request and answers
   with row counts straight from Postgres. If it does not answer, the run stops here and nothing is wiped.
2. Wipes: all replicas stop writing, then `bookings` and `flights` are dropped. Other collections stay.
3. Runs: Debezium reads the rows from Postgres again, and they flow through Kafka and this transform. Each run has its
   own consumer group, which starts after everything already in Kafka, and drops events with an older log position.
4. Checks: once every row has arrived, it compares row counts, and legs without a flight, with the source.

A sample takes the lowest booking ids with their legs, passengers and flights. Until the next full run, live changes
to rows outside the sample are ignored. The page can be read by anyone with the link; only Migrate needs the password,
and without `DASHBOARD_PASSWORD` it is off. State is kept in `migration_control`, `migration_pods` and `migration_plans`.

## Test
    docker run -d -p 27017:27017 mongo:8
    TEST_MONGO_URI=mongodb://localhost:27017 go test ./...

## Good to know
- Needs MongoDB 5.2 or later, and `REPLICA IDENTITY FULL` on the source tables.
- Column names come from the published postgres_air schema. If a column is missing, the event goes to the
  DLQ and the error names the column. Fix it in `mapping.go`.
- **Resetting the demo:** if Postgres is rebuilt, drop the MongoDB database too and use a new
  `KAFKA_GROUP_ID` and fresh topics. Old documents carry higher log positions (`lsn`) and would block new events.
- If MongoDB stays unreachable or full, the process exits without committing offsets and continues from the
  same place after a restart.

## Differences from the Phase 2 spec
- Child upserts are one atomic pipeline update instead of two steps. Same result, no duplicate-key step.
- The unique `bookingRef` index is partial. Otherwise two bookings whose children arrive first would collide.
- Flights not in the cache are fetched with one query per batch instead of one per flight.
- MongoDB computes the merged document, so size is guarded by a 1 MB event limit and 100 array elements.
