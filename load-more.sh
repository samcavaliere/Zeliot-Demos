#!/usr/bin/env bash
# Runs on the source VM. Adds bookings from the original dump until the four migrated tables hold about ROWS rows.
# Existing rows are not touched. New bookings get higher ids than the 5,000 lowest existing ones, so the 500 and
# 5,000 samples stay the same.
# Usage: ./load-more.sh [ROWS]     default 4000000
# The new rows are kept out of the change stream: the next full migration reads them from the tables.
# Works in a temporary database (pgair_load) that is dropped at the end. After an interruption, run it again: it first
# repairs the publications, then starts over or continues.
set -euo pipefail
ROWS=${1:-4000000}; PUBS=${PUBS:-dbz_pgair_vt condense_cdc}; T="booking booking_leg passenger"; SAMPLE=5000
D=docker; $D ps >/dev/null 2>&1 || D="sudo docker"
PG=${PG:-$($D ps --filter label=com.docker.compose.service=postgres --format '{{.Names}}' | head -1)}
DUMP=${DUMP:-/dump/postgres_air_2023.backup}
qi() { local db=$1; shift; $D exec -i "$PG" psql -h localhost -U postgres -d "$db" -v ON_ERROR_STOP=1 -qAt "$@"; }
q() { qi "$@" </dev/null; }
say() { printf '%s  %s\n' "$(date +%T)" "$*"; }
count() { q postgres_air -F' ' -c "SELECT (SELECT count(*) FROM postgres_air.flight),(SELECT count(*) FROM postgres_air.booking),
  (SELECT count(*) FROM postgres_air.booking_leg),(SELECT count(*) FROM postgres_air.passenger)"; }
has_db() { [ "$(q postgres -c "SELECT count(*) FROM pg_database WHERE datname='pgair_load'")" = 1 ]; }
# How many of the three tables a publication holds. Those taken out are written down in pgair_load first.
held() { q postgres_air -c "SELECT count(*) FROM pg_publication_tables WHERE pubname='$1' AND schemaname='postgres_air' AND tablename IN ('booking','booking_leg','passenger')"; }
LIST=$(for p in $T; do printf 'postgres_air.%s,' "$p"; done); LIST=${LIST%,}
publish() { local p bad=0; for p in $(q pgair_load -c 'SELECT name FROM withdrawn'); do
    [ "$(held "$p")" = 3 ] || q postgres_air -c "ALTER PUBLICATION $p ADD TABLE $LIST" || true
    if [ "$(held "$p")" = 3 ]; then q pgair_load -c "DELETE FROM withdrawn WHERE name='$p'"; say "publication $p is complete"
    else say "WARNING: publication $p lacks tables; live changes would be missed. Run this script again."; bad=1; fi
  done; return $bad; }

if has_db; then
  say "found the temporary database of an earlier run"
  [ -z "$(q pgair_load -c "SELECT to_regclass('public.withdrawn')")" ] || publish
  if [ -z "$(q pgair_load -c "SELECT to_regclass('public.restored')")" ]; then say "its restore was not finished, starting over"; q postgres -c 'DROP DATABASE pgair_load'; fi
fi
FREE=$(df --output=avail -BG / | tail -1 | tr -dc 0-9)
[ "$FREE" -ge 20 ] || { echo "Only $FREE GB free, 20 needed. No rows were added."; exit 1; }
read -r F B L P <<<"$(count)"; say "now: flights $F, bookings $B, legs $L, passengers $P, total $((F + B + L + P))"
[ "$B" -ge $SAMPLE ] || { echo "Fewer than $SAMPLE bookings. No rows were added."; exit 1; }

if ! has_db; then
  say "restoring three tables from the dump into a temporary database (several minutes)"
  q postgres -c 'CREATE DATABASE pgair_load'
  q pgair_load -c 'CREATE SCHEMA postgres_air' -c 'CREATE TABLE withdrawn (name text PRIMARY KEY)'
  # Without indexes and foreign keys. Unlogged, so that this copy writes next to nothing to the WAL.
  # Errors are only noted, because the row counts are checked below.
  restore() { $D exec "$PG" pg_restore -h localhost -U postgres -d pgair_load --no-owner --section="$1" -n postgres_air \
    -t booking -t booking_leg -t passenger "$DUMP" >/dev/null 2>>/tmp/load-more.err || true; }
  : > /tmp/load-more.err; restore pre-data
  for t in $T; do q pgair_load -c "ALTER TABLE postgres_air.$t SET UNLOGGED"; done
  restore data
  q pgair_load -c 'CREATE INDEX ON postgres_air.booking (booking_id)' -c 'ANALYZE' -c 'CREATE TABLE restored ()'
fi
# Bookings wanted in total, from the average number of legs and passengers per booking in the dump.
read -r N DL DP <<<"$(q pgair_load -F' ' -c "SELECT count(*),(SELECT count(*) FROM postgres_air.booking_leg),(SELECT count(*) FROM postgres_air.passenger) FROM postgres_air.booking")"
[ "$N" -gt "$B" ] && [ "$DL" -gt "$N" ] && [ "$DP" -gt "$N" ] || { q postgres -c 'DROP DATABASE pgair_load'
  echo "The dump did not restore completely ($N, $DL, $DP); see /tmp/load-more.err. No rows were added."; exit 1; }
KEEP=$(( (ROWS - F) * N / (N + DL + DP) ))
if [ "$KEEP" -le "$B" ]; then q postgres -c 'DROP DATABASE pgair_load'; echo "Postgres already holds about that many rows. No rows were added."; exit 0; fi

# The bookings to add: not there yet, and above the lowest $SAMPLE existing ones.
ABOVE=$(q postgres_air -c "SELECT max(booking_id) FROM (SELECT booking_id FROM postgres_air.booking ORDER BY 1 LIMIT $SAMPLE) x")
q pgair_load -c 'DROP TABLE IF EXISTS live, wanted' -c 'CREATE UNLOGGED TABLE live (booking_id bigint PRIMARY KEY)'
q postgres_air -c 'COPY (SELECT booking_id FROM postgres_air.booking) TO STDOUT' | qi pgair_load -c 'COPY live FROM STDIN'
q pgair_load -c "CREATE UNLOGGED TABLE wanted AS SELECT booking_id FROM postgres_air.booking b WHERE booking_id > $ABOVE
  AND NOT EXISTS (SELECT 1 FROM live WHERE live.booking_id = b.booking_id) ORDER BY 1 LIMIT $((KEEP - B))" -c 'CREATE UNIQUE INDEX ON wanted (booking_id)' -c 'ANALYZE wanted'
read -r AB AL AP <<<"$(q pgair_load -F' ' -c "SELECT (SELECT count(*) FROM wanted),(SELECT count(*) FROM postgres_air.booking_leg JOIN wanted USING (booking_id)),(SELECT count(*) FROM postgres_air.passenger JOIN wanted USING (booking_id))")"
[ "$AB" -gt 0 ] && [ "$AL" -gt 0 ] && [ "$AP" -gt 0 ] || { echo "Found nothing to add ($AB, $AL, $AP). No rows were added."; exit 1; }
say "adding $AB bookings, $AL legs, $AP passengers, all with booking_id > $ABOVE"

cols() { q postgres_air -c "SELECT string_agg(quote_ident(column_name), ',' ORDER BY ordinal_position) FROM information_schema.columns
  WHERE table_schema='postgres_air' AND table_name='$1' AND is_generated='NEVER'"; }
sample() { q postgres_air -c "SELECT md5(string_agg(booking_id::text, ',' ORDER BY booking_id)) FROM (SELECT booking_id FROM postgres_air.booking ORDER BY 1 LIMIT $SAMPLE) x"; }
BEFORE=$(sample)
trap 'publish' EXIT
for p in $PUBS; do case "$(held "$p")" in
  0) ;;
  3) q pgair_load -c "INSERT INTO withdrawn VALUES ('$p')"; q postgres_air -c "ALTER PUBLICATION $p DROP TABLE $LIST";;
  *) echo "Publication $p holds only some of the tables. No rows were added."; exit 1;;
esac; done
{ # one transaction: all three tables or nothing. Foreign keys are not checked here but counted at the end.
  echo "BEGIN; SET LOCAL session_replication_role = replica;"
  for t in $T; do
    C=$(cols "$t"); echo "COPY postgres_air.$t ($C) FROM STDIN;"
    q pgair_load -c "COPY (SELECT $C FROM postgres_air.$t WHERE booking_id IN (SELECT booking_id FROM wanted)) TO STDOUT"
    echo '\.'
  done
  # Fails, and so undoes everything, if a copy was cut short.
  echo "SELECT 1/(CASE WHEN (SELECT count(*) FROM postgres_air.booking)=$((B + AB)) AND (SELECT count(*) FROM postgres_air.booking_leg)=$((L + AL))
    AND (SELECT count(*) FROM postgres_air.passenger)=$((P + AP)) THEN 1 ELSE 0 END) \\g /dev/null"
  echo "COMMIT;"
} | qi postgres_air
publish; trap - EXIT
q postgres_air -c 'VACUUM ANALYZE postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger'
[ "$(sample)" = "$BEFORE" ] && say "the lowest $SAMPLE bookings are unchanged" || say "WARNING: the lowest $SAMPLE bookings have changed"
orphans() { q postgres_air -c "SELECT count(*) FROM postgres_air.$1 c WHERE c.$3 IS NOT NULL AND NOT EXISTS (SELECT 1 FROM postgres_air.$2 p WHERE p.$3 = c.$3)"; }
say "without a parent: legs/flight $(orphans booking_leg flight flight_id), bookings/account $(orphans booking account account_id), passengers/account $(orphans passenger account account_id)"
q postgres -c 'DROP DATABASE pgair_load'
read -r F B L P <<<"$(count)"; say "done: flights $F, bookings $B, legs $L, passengers $P, total $((F + B + L + P))"
q postgres -F' ' -c "SELECT 'slot', slot_name, 'holds', pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots"
df -h / | tail -1
