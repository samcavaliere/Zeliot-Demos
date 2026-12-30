# Postgres CDC for Condense

One app that reads Postgres and writes every change to Kafka. Debezium Server does the reading; a small Go program
starts it, watches it, and has it read the tables again when a migration dashboard asks for that. There is no VM
program, no Kafka Connect and no bridge.

- `main.go`: settings, health page. `debezium.go`: runs Debezium. `source.go`: answers Migrate. `compare.go`: the
  dashboard's query examples. `application.properties`: the Debezium settings.
- `setup-postgres.sh`: prepares the source (TLS, a read-only login, access rules, publication).
- `build.sh`: makes `app-bin` and `debezium.tar.gz`. Both are committed, so Condense only copies files.

## Run in Condense
1. In the app's editor: `rm -rf /tmp/z && git clone -q --depth 1 -b pgair-cdc https://github.com/samcavaliere/Zeliot-Demos /tmp/z && cp -r /tmp/z/* /home/condense/workspace/`
2. ENV fields: see `.env.example`. Mark `KAFKA_PASSWORD` and `PG_PASSWORD` as passwords.
3. Turn on **Expose HTTPs Server**, port 8080. One replica only. 1 CPU and 1000 MiB read about 25,000 rows/s in a local
   test; 500m and 700 MiB also work, at about half the speed.

`GET /healthz` returns `{"ok":true,"batches":n,"records":n}`; `ok` is false while Debezium is not running.

## How it works
- The replication slot `condense_cdc` in Postgres keeps the position, so the app stores nothing and can be restarted at
  any time. A few events may then be sent twice, which the transform allows for.
- **If the app is removed, drop the slot**, or Postgres keeps its log files forever:
  `SELECT pg_drop_replication_slot('condense_cdc')`
- Migrate: the app polls `<dashboard>/api/request` every second, answers with row counts on topic `pgair.control`, and
  once MongoDB is wiped signals Debezium (through a local file) to read the rows, in slices of 20,000 bookings. If
  Debezium stops or does not react, it is started again and the slice is repeated. One migration at a time.
- The login can only read the four tables and call one function that adds the demo indexes for the query examples.

## Test
    docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16
    TEST_PG_DSN=postgres://postgres:postgres@localhost:5432/postgres go test ./...
