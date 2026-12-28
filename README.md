# postgres_air to MongoDB transform for Condense

Reads the four Debezium topics (`flight`, `booking`, `booking_leg`, `passenger`) and writes
`bookings` (legs and passengers embedded) and `flights` straight to MongoDB. It creates its own indexes.
Rejected events go to `DLQ_TOPIC` with source topic, partition, offset, error and payload.

## Run in Condense
1. Applications > Create Application, type **Go** (if offered), and open its editor.
2. In a new terminal there, check that the editor belongs to this app (the last line empties its workspace), then run:

       rm -rf /tmp/zd
       git clone --depth 1 -b pgair-transform https://github.com/samcavaliere/Zeliot-Demos /tmp/zd
       rm -rf /home/condense/workspace/* && cp -r /tmp/zd/pgair-transform/. /home/condense/workspace/

3. Publish Application. Declare the variables from `.env.example` as ENV fields; Condense does not
   inject Kafka settings itself. Mark `KAFKA_PASSWORD` and `MONGO_URI` as passwords and type them only
   into the deploy form.
4. Deploy. The first log line should be `transform started`.

It consumes and writes by itself, so it needs no separate Kafka Input or MongoDB output connector.
If the brokers do not auto-create topics, create `pgair.dlq` first.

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
