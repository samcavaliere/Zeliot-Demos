# pgair-bridge: Postgres CDC into Condense over HTTPS

Gets Debezium change events from a source VM into Condense Kafka when the VM cannot reach the broker port.
The VM only needs outbound HTTPS.

```
VM: Postgres -> Debezium -> local Kafka -> forwarder --HTTPS--> Condense: pgair-bridge -> Condense Kafka -> pgair transform -> MongoDB
```

- `main.go`: **pgair-bridge**, a Condense app. `POST /v1/records` with `Authorization: Bearer <BRIDGE_TOKEN>` and
  `{"records":[{"topic","key","value"}]}` (key/value base64). Produces the batch in order and answers 200 only after
  Kafka acknowledges every record, so the forwarder retries anything not confirmed. Only topics starting with
  `TOPIC_PREFIX` are accepted. Creates missing topics with `TOPIC_PARTITIONS` if the user is allowed to. `GET /healthz` shows counts.
- `forwarder/`: runs on the VM. Reads `^pgair\.postgres_air\..*` from the local Kafka, sends batches of up to `BATCH_BYTES`,
  commits local offsets after a 200. Topic, key (booking_id) and value are passed through unchanged, so keys,
  partitioning, `lsn` and deletes reach the transform exactly as Debezium wrote them.
  With `DASHBOARD_URL` set it also serves the dashboard's Migrate button: it polls `<dashboard>/api/request`, counts the
  chosen rows in Postgres, sends the counts to topic `pgair.control` through the bridge, and once MongoDB is wiped has
  Debezium read those rows (signalled blocking snapshots, in slices). Install it with `update-forwarder.sh <dashboard URL>`.
  Several dashboards, each with its own database, can share one source: list all their URLs. They migrate one at a time;
  a request during another one's run is refused before anything is wiped.
- `pgair-vm.sh`: one script on the VM. `bridge` (main path) or `local` (backup: transform on the VM, Atlas db `pgair_vmtest`),
  plus `status` and `down`. It trims postgres_air to `KEEP` bookings (asks first, keeps the dump), starts Kafka and
  Debezium, and ends with Postgres vs MongoDB counts. Secrets are asked at hidden prompts.

## Deploy the bridge in Condense
1. Applications > Create Application, Go. In its terminal:

       rm -rf /tmp/zb && git clone -q --depth 1 -b pgair-bridge https://github.com/samcavaliere/Zeliot-Demos /tmp/zb
       rm -rf /tmp/zb/.git && rm -rf /home/condense/workspace/* && cp -r /tmp/zb/. /home/condense/workspace/

2. ENV fields from `.env.example`; mark `KAFKA_PASSWORD` and `BRIDGE_TOKEN` as passwords. Turn on **Expose HTTPs Server**, port 8080.
3. Publish, deploy, copy the HTTPS URL. `curl <url>/healthz` should print `{"ok":true,...}`.

Builds with Go 1.26. Tested end to end with the condense-pgair transform (counts, updates, deletes, topic creation).
