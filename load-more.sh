#!/usr/bin/env bash
# Runs on the source VM. Adds bookings from the original dump until the four migrated tables hold about ROWS rows.
# Bookings already there are not touched, so the 500 and 5,000 samples stay the same.
# Usage: ./load-more.sh [ROWS]     default 4000000
# The new rows are kept out of the change stream: the next full migration reads them from the tables.
# Works in a temporary database (pgair_load) that is dropped at the end. Can be run again after an interruption.
set -euo pipefail
ROWS=${1:-4000000}; PUBS=${PUBS:-dbz_pgair_vt condense_cdc}; T="booking booking_leg passenger"
D=docker; $D ps >/dev/null 2>&1 || D="sudo docker"
PG=${PG:-$($D ps --filter label=com.docker.compose.service=postgres --format '{{.Names}}' | head -1)}
DUMP=${DUMP:-/dump/postgres_air_2023.backup}
q() { local db=$1; shift; $D exec -i "$PG" psql -h localhost -U postgres -d "$db" -v ON_ERROR_STOP=1 -qAt "$@"; }
say() { printf '%s  %s\n' "$(date +%T)" "$*"; }
count() { q postgres_air -F' ' -c "SELECT (SELECT count(*) FROM postgres_air.flight),(SELECT count(*) FROM postgres_air.booking),
  (SELECT count(*) FROM postgres_air.booking_leg),(SELECT count(*) FROM postgres_air.passenger)" </dev/null; }
# Only publications that exist and hold the three tables are touched, and they get the tables back at the end.
held() { q postgres_air -c "SELECT count(*) FROM pg_publication_tables WHERE pubname='$1' AND schemaname='postgres_air' AND tablename IN ('booking','booking_leg','passenger')" </dev/null; }
LIST=$(for p in $T; do printf 'postgres_air.%s,' "$p"; done); LIST=${LIST%,}
OUT=""
publish() { local p bad=0; for p in $OUT; do
    q postgres_air -c "ALTER PUBLICATION $p ADD TABLE $LIST" </dev/null || true
    [ "$(held "$p")" = 3 ] || { say "WARNING: publication $p lacks tables; live changes would be missed"; bad=1; }
  done; return $bad; }

FREE=$(df --output=avail -BG / | tail -1 | tr -dc 0-9)
[ "$FREE" -ge 20 ] || { echo "Only $FREE GB free, 20 needed. Nothing was changed."; exit 1; }
read -r F B L P <<<"$(count)"; say "now: flights $F, bookings $B, legs $L, passengers $P, total $((F + B + L + P))"

if [ "$(q postgres -c "SELECT count(*) FROM pg_database WHERE datname='pgair_load'" </dev/null)" = 0 ]; then
  say "restoring three tables from the dump into a temporary database (several minutes)"
  q postgres -c 'CREATE DATABASE pgair_load' </dev/null
  q pgair_load -c 'CREATE SCHEMA postgres_air' </dev/null
  # Without indexes and foreign keys; the exit code is ignored and the row counts are checked instead.
  $D exec "$PG" pg_restore -h localhost -U postgres -d pgair_load --no-owner --section=pre-data --section=data -n postgres_air \
    -t booking -t booking_leg -t passenger "$DUMP" >/dev/null 2>/tmp/load-more.err || true
  q pgair_load -c 'ALTER TABLE postgres_air.booking ADD PRIMARY KEY (booking_id)' -c 'ANALYZE' </dev/null
fi
# Bookings to keep in total, from the average number of legs and passengers per booking in the dump.
read -r N DL DP <<<"$(q pgair_load -F' ' -c "SELECT count(*),(SELECT count(*) FROM postgres_air.booking_leg),(SELECT count(*) FROM postgres_air.passenger) FROM postgres_air.booking" </dev/null)"
[ "$N" -gt "$B" ] && [ "$DL" -gt "$N" ] && [ "$DP" -gt "$N" ] || { echo "The restore looks incomplete ($N, $DL, $DP); see /tmp/load-more.err. Nothing was changed."; exit 1; }
KEEP=$(( (ROWS - F) * N / (N + DL + DP) )); [ "$KEEP" -le "$N" ] || KEEP=$N
[ "$KEEP" -gt "$B" ] || { echo "Postgres already holds that many rows. Nothing was changed."; exit 1; }
LAST=$(q postgres_air -c 'SELECT max(booking_id) FROM postgres_air.booking' </dev/null)
UPTO=$(q pgair_load -c "SELECT max(booking_id) FROM (SELECT booking_id FROM postgres_air.booking ORDER BY 1 LIMIT $KEEP) x" </dev/null)
say "adding bookings $LAST < id <= $UPTO (dump has $N bookings)"

cols() { q postgres_air -c "SELECT string_agg(quote_ident(column_name), ',' ORDER BY ordinal_position) FROM information_schema.columns
  WHERE table_schema='postgres_air' AND table_name='$1' AND is_generated='NEVER'" </dev/null; }
trap 'publish' EXIT
for p in $PUBS; do case "$(held "$p")" in
  0) ;;
  3) q postgres_air -c "ALTER PUBLICATION $p DROP TABLE $LIST" </dev/null; OUT="$OUT $p";;
  *) echo "Publication $p holds only some of the tables. No rows were added."; exit 1;;
esac; done
{ # one transaction: all three tables or nothing. Foreign keys hold already in the dump, so they are not checked again.
  echo "BEGIN; SET LOCAL session_replication_role = replica;"
  for t in $T; do
    C=$(cols "$t"); echo "COPY postgres_air.$t ($C) FROM STDIN;"
    q pgair_load -c "COPY (SELECT $C FROM postgres_air.$t WHERE booking_id > $LAST AND booking_id <= $UPTO) TO STDOUT" </dev/null
    echo '\.'
  done
  echo "COMMIT;"
} | q postgres_air
publish; trap - EXIT
q postgres_air -c 'VACUUM ANALYZE postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger' </dev/null
O=$(q postgres_air -c "SELECT (SELECT count(*) FROM postgres_air.booking_leg l LEFT JOIN postgres_air.flight f USING (flight_id) WHERE f.flight_id IS NULL)" </dev/null)
read -r F B L P <<<"$(count)"; say "done: flights $F, bookings $B, legs $L, passengers $P, total $((F + B + L + P)); legs without a flight: $O"
q postgres -c 'DROP DATABASE pgair_load' </dev/null
df -h / | tail -1
