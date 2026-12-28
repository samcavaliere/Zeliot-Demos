#!/usr/bin/env bash
# Runs on pgair-vm in ~/pgair-demo. Postgres -> Debezium -> VM-local Kafka -> then either
#   bridge : forwarder -> HTTPS -> pgair-bridge in Condense -> Condense Kafka -> transform in Condense (main path)
#   local  : transform on this VM -> Atlas database pgair_vmtest (backup path)
# Usage: ./pgair-vm.sh bridge | local | status | down
# Secrets are read at hidden prompts (or from env vars of the same name); never stored on disk.
set -euo pipefail
cd "$(dirname "$0")"
MODE=${1:-status}
KEEP=${KEEP:-50000}
REPO=${REPO:-https://github.com/samcavaliere/Zeliot-Demos.git}
FWD_CTX=${FWD_CTX:-$REPO#pgair-bridge}
TRANSFORM_CTX=${TRANSFORM_CTX:-$REPO#condense-pgair}
DBZ_IMAGE=${DBZ_IMAGE:-debezium/connect:3.0.0.Final}
K=pgair-vt-kafka; C=pgair-vt-connect; F=pgair-vt-forwarder; T=pgair-vt-transform
psql_in() { docker compose exec -T postgres psql -U postgres -d postgres_air -v ON_ERROR_STOP=1 -qAt "$@"; }
psql() { psql_in "$@" </dev/null; }
say() { printf '\n== %s\n' "$*"; }
ask_secret() { # name prompt
  if [ -z "${!1:-}" ]; then read -rsp "$2: " "$1"; echo; fi
  export "$1"
}
pg_counts() {
  psql -F' ' -c "SELECT (SELECT count(*) FROM postgres_air.booking),(SELECT count(*) FROM postgres_air.flight),
   (SELECT count(*) FROM postgres_air.booking_leg),(SELECT count(*) FROM postgres_air.passenger)"
}
mongo_counts() { # db -> "bookings flights legs passengers"
  cat > /tmp/pgair-count.js <<'JS'
const d = db.getSiblingDB(process.env.DB);
const b = d.bookings.aggregate([{$match: {_deleted: {$ne: true}}}, {$group: {_id: null, n: {$sum: 1},
  l: {$sum: {$size: {$ifNull: ["$legs", []]}}}, p: {$sum: {$size: {$ifNull: ["$passengers", []]}}}}}]).toArray()[0] || {n: 0, l: 0, p: 0};
print(b.n, d.flights.countDocuments(), b.l, b.p);
JS
  docker run --rm --network "$NET" -e MONGO_URI -e DB="$1" -v /tmp/pgair-count.js:/c.js:ro mongo:8 \
    sh -c 'mongosh "$MONGO_URI" --quiet --file /c.js' 2>/dev/null | tail -1
}

say "Postgres"
docker compose up -d postgres >/dev/null </dev/null
for i in $(seq 30); do docker compose exec -T postgres pg_isready -q -U postgres </dev/null && break; sleep 2; done
NET=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$(docker compose ps -q postgres)")

if [ "$MODE" = down ]; then
  docker rm -f $F $T $C $K 2>/dev/null || true
  psql -c "SELECT pg_drop_replication_slot('pgair_vt') FROM pg_replication_slots WHERE slot_name='pgair_vt';" >/dev/null
  psql -c "DROP PUBLICATION IF EXISTS dbz_pgair_vt;"
  echo "Stopped test containers, dropped slot pgair_vt. Postgres and data kept."; exit 0
fi
if [ "$MODE" = status ]; then
  docker ps -a --filter name=pgair-vt --format '{{.Names}}\t{{.Status}}'
  docker exec $C curl -s localhost:8083/connectors/pgair/status 2>/dev/null | head -c 400; echo
  echo "Postgres (bookings flights legs passengers): $(pg_counts)"; exit 0
fi
[ "$MODE" = bridge ] || [ "$MODE" = local ] || { echo "Usage: $0 bridge|local|status|down"; exit 1; }

read -r NB NF NL NP <<<"$(pg_counts)"
[ "$NB" -gt 0 ] || { echo "postgres_air has no bookings. Restore it first (guide step 3)."; exit 1; }
echo "bookings=$NB flights=$NF legs=$NL passengers=$NP"

if [ "$NB" -gt $((KEEP * 12 / 10)) ]; then
  DUMP=$(ls -1 dump/ 2>/dev/null | head -1 || true)
  [ -n "$DUMP" ] || { echo "No file in dump/, so the full data could not be restored. Not trimming."; exit 1; }
  echo "About to DELETE all but the first $KEEP bookings, plus their legs and passengers and the flights they use."
  echo "Tables that reference these (e.g. boarding_pass) are emptied. dump/$DUMP stays for a full restore."
  read -rp "Type TRIM to continue: " ok; [ "$ok" = TRIM ] || { echo "Cancelled."; exit 1; }
  psql_in -v keep="$KEEP" <<'SQL'
BEGIN;
CREATE TEMP TABLE kb AS SELECT * FROM postgres_air.booking ORDER BY booking_id LIMIT :keep;
CREATE TEMP TABLE kl AS SELECT * FROM postgres_air.booking_leg WHERE booking_id IN (SELECT booking_id FROM kb);
CREATE TEMP TABLE kp AS SELECT * FROM postgres_air.passenger WHERE booking_id IN (SELECT booking_id FROM kb);
CREATE TEMP TABLE kf AS SELECT * FROM postgres_air.flight WHERE flight_id IN (SELECT flight_id FROM kl);
TRUNCATE postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger, postgres_air.flight CASCADE;
INSERT INTO postgres_air.flight OVERRIDING SYSTEM VALUE SELECT * FROM kf;
INSERT INTO postgres_air.booking OVERRIDING SYSTEM VALUE SELECT * FROM kb;
INSERT INTO postgres_air.booking_leg OVERRIDING SYSTEM VALUE SELECT * FROM kl;
INSERT INTO postgres_air.passenger OVERRIDING SYSTEM VALUE SELECT * FROM kp;
COMMIT;
ANALYZE postgres_air.flight, postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger;
SQL
  read -r NB NF NL NP <<<"$(pg_counts)"; echo "Trimmed: bookings=$NB flights=$NF legs=$NL passengers=$NP"
fi
for t in booking booking_leg passenger flight; do psql -c "ALTER TABLE postgres_air.$t REPLICA IDENTITY FULL;"; done

if [ "$MODE" = bridge ]; then
  [ -n "${BRIDGE_URL:-}" ] || read -rp "Bridge HTTPS URL from Condense (Expose HTTPs Server): " BRIDGE_URL
  ask_secret BRIDGE_TOKEN "BRIDGE_TOKEN (same as in the Condense deploy form)"
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $BRIDGE_TOKEN" \
    -H 'Content-Type: application/json' -d '{"records":[]}' "${BRIDGE_URL%/}/v1/records" || true)
  [ "$code" = 200 ] || { echo "Bridge check failed (HTTP $code). Check the URL, token and that the app is running."; exit 1; }
  echo "Bridge reachable and token accepted."
  ask_secret MONGO_URI "Atlas MONGO_URI for the final counts (Enter to skip)"
  MDB=${MONGO_DB:-pgair}
else
  ask_secret MONGO_URI "Atlas MONGO_URI"
  [ -n "$MONGO_URI" ] || { echo "MONGO_URI is required for local mode."; exit 1; }
  MDB=${MONGO_DB:-pgair_vmtest}
fi

say "Kafka (VM-local, not exposed)"
if ! docker ps -q --filter name=^$K$ | grep -q .; then
  docker rm -f $K >/dev/null 2>&1 || true
  docker run -d --name $K --network "$NET" --restart unless-stopped \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$K:9092 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:3.9.0 >/dev/null
fi
for i in $(seq 30); do docker exec $K /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break; sleep 3; done

say "Debezium Connect"
if ! docker ps -q --filter name=^$C$ | grep -q .; then
  docker rm -f $C >/dev/null 2>&1 || true
  docker run -d --name $C --network "$NET" --restart unless-stopped -e BOOTSTRAP_SERVERS=$K:9092 -e GROUP_ID=pgair-vt-connect \
    -e CONFIG_STORAGE_TOPIC=vt_configs -e OFFSET_STORAGE_TOPIC=vt_offsets -e STATUS_STORAGE_TOPIC=vt_status "$DBZ_IMAGE" >/dev/null
fi
for i in $(seq 60); do docker exec $C curl -sf localhost:8083/ >/dev/null 2>&1 && break; sleep 3; done
docker exec -i $C curl -sf -X PUT localhost:8083/connectors/pgair/config -H 'Content-Type: application/json' -d @- >/dev/null <<'JSON'
{"connector.class":"io.debezium.connector.postgresql.PostgresConnector",
 "database.hostname":"postgres","database.port":"5432","database.user":"postgres","database.password":"postgres",
 "database.dbname":"postgres_air","plugin.name":"pgoutput","slot.name":"pgair_vt",
 "publication.name":"dbz_pgair_vt","publication.autocreate.mode":"filtered","topic.prefix":"pgair",
 "table.include.list":"postgres_air.flight,postgres_air.booking,postgres_air.booking_leg,postgres_air.passenger",
 "message.key.columns":"postgres_air.booking_leg:booking_id;postgres_air.passenger:booking_id",
 "decimal.handling.mode":"string","time.precision.mode":"connect","tombstones.on.delete":"true",
 "topic.creation.default.partitions":"12","topic.creation.default.replication.factor":"1"}
JSON
echo "Connector registered (snapshot starts now)."

if [ "$MODE" = bridge ]; then
  say "Forwarder -> Condense bridge"
  docker image inspect pgair-forwarder >/dev/null 2>&1 || docker build -q -t pgair-forwarder -f forwarder/Dockerfile "$FWD_CTX" >/dev/null
  docker rm -f $F >/dev/null 2>&1 || true
  docker run -d --name $F --network "$NET" --restart unless-stopped -e SRC_BROKERS=$K:9092 \
    -e BRIDGE_URL="$BRIDGE_URL" -e BRIDGE_TOKEN -e BATCH_BYTES="${BATCH_BYTES:-800000}" pgair-forwarder >/dev/null
  sleep 3; docker logs $F 2>&1 | tail -2
else
  say "Transform on this VM -> Atlas db $MDB"
  docker image inspect pgair-transform:vt >/dev/null 2>&1 || docker build -q -t pgair-transform:vt "$TRANSFORM_CTX" >/dev/null
  docker rm -f $T >/dev/null 2>&1 || true
  docker run -d --name $T --network "$NET" --restart unless-stopped -e KAFKA_BROKERS=$K:9092 -e MONGO_URI \
    -e MONGO_DB="$MDB" -e KAFKA_GROUP_ID=pgair-vt-transform -e DLQ_TOPIC=pgair.dlq pgair-transform:vt >/dev/null
  sleep 3; docker logs $T 2>&1 | tail -2
fi

[ -n "${MONGO_URI:-}" ] || { echo "Done. Watch: docker logs -f $F"; exit 0; }
say "Waiting for MongoDB ($MDB) to catch up (up to ${WAIT_MIN:-30} min)"
want="$NB $NF $NL $NP"; got=""
for i in $(seq $(( ${WAIT_MIN:-30} * 4 ))); do
  got=$(mongo_counts "$MDB"); printf '\r  mongo: %-40s target: %s' "$got" "$want"
  [ "$got" = "$want" ] && break; sleep 15
done; echo
printf '\n%-12s %10s %10s\n' table postgres mongodb
read -r MB MF ML MP <<<"${got:-0 0 0 0}"
printf '%-12s %10s %10s\n' bookings "$NB" "$MB" flights "$NF" "$MF" legs "$NL" "$ML" passengers "$NP" "$MP"
[ "$got" = "$want" ] && echo "MATCH" || echo "NOT YET EQUAL: check 'docker logs $F' / '$T' and the pgair.dlq topic"
