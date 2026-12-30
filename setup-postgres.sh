#!/usr/bin/env bash
# Runs on the source VM. Prepares Postgres (a Docker container) for the Postgres CDC app in Condense:
# TLS with its own certificate, a login that can only read the four migrated tables, and access rules that
# let that login in from Condense's address only. Can be run again; an existing password is kept.
# It does not publish the port or open the firewall.
# Usage: ./setup-postgres.sh <public address of this VM> <Condense's address>
set -euo pipefail
HOST=$1; FROM=$2; DB=postgres_air; U=condense_cdc
D=docker; $D ps >/dev/null 2>&1 || D="sudo docker"
PG=${PG:-$($D ps --filter label=com.docker.compose.service=postgres --format '{{.Names}}' | head -1)}
q() { $D exec -i "$PG" psql -h localhost -U postgres -d $DB -v ON_ERROR_STOP=1 -qAt "$@"; }
in_pg() { $D exec -u postgres "$PG" sh -ec "$1"; }
umask 077; mkdir -p ~/pg-cdc

echo "== Certificate"
in_pg "cd \$PGDATA; [ -f cdc.crt ] || openssl req -x509 -newkey rsa:2048 -nodes -days 825 -keyout cdc.key -out cdc.crt \
  -subj /CN=pgair -addext subjectAltName=IP:$HOST 2>/dev/null; chmod 600 cdc.key"
in_pg 'base64 -w0 $PGDATA/cdc.crt' > ~/pg-cdc/ca.txt      # goes into the ENV field PG_CA; not secret
q -c "ALTER SYSTEM SET ssl_cert_file='cdc.crt'" -c "ALTER SYSTEM SET ssl_key_file='cdc.key'" \
  -c "ALTER SYSTEM SET ssl=on" -c "ALTER SYSTEM SET ssl_min_protocol_version='TLSv1.2'" </dev/null

echo "== Login and rights"
[ -s ~/pg-cdc/password ] || openssl rand -hex 24 > ~/pg-cdc/password
P=$(cat ~/pg-cdc/password)
q <<SQL
SET password_encryption='scram-sha-256';
DO \$\$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='$U') THEN CREATE ROLE $U; END IF; END \$\$;
ALTER ROLE $U LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 8 PASSWORD '$P';
GRANT CONNECT ON DATABASE $DB TO $U;
GRANT USAGE ON SCHEMA postgres_air TO $U;
GRANT SELECT ON postgres_air.flight, postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger TO $U;
-- For the dashboard's query examples: the app calls this in a transaction that it rolls back.
CREATE OR REPLACE FUNCTION postgres_air.demo_indexes() RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=postgres_air,pg_temp AS '
  CREATE INDEX demo_leg_booking ON postgres_air.booking_leg (booking_id);
  CREATE INDEX demo_leg_flight ON postgres_air.booking_leg (flight_id);
  CREATE INDEX demo_passenger_booking ON postgres_air.passenger (booking_id)';
REVOKE ALL ON FUNCTION postgres_air.demo_indexes() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION postgres_air.demo_indexes() TO $U;
DO \$\$ BEGIN IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='$U') THEN
  CREATE PUBLICATION $U FOR TABLE postgres_air.flight, postgres_air.booking, postgres_air.booking_leg, postgres_air.passenger; END IF; END \$\$;
SQL

echo "== Access rules"
in_pg 'cd $PGDATA; [ -f pg_hba.conf.before-cdc ] || cp pg_hba.conf pg_hba.conf.before-cdc'
{ echo "local all all trust"; echo "host all all 127.0.0.1/32 trust"; echo "host all all ::1/128 trust"
  echo "hostssl $DB $U $FROM/32 scram-sha-256"
  # Other containers on this VM keep their access. The gateway address could hide an outside client, so it gets none.
  for n in $($D inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$PG"); do
    $D network inspect -f '{{range .IPAM.Config}}host all all {{.Gateway}}/32 reject{{"\n"}}host all all {{.Subnet}} scram-sha-256{{"\n"}}{{end}}' "$n"
  done; } | grep . | $D exec -i -u postgres "$PG" sh -c 'cat > $PGDATA/pg_hba.conf'
q -c "SELECT pg_reload_conf()" </dev/null >/dev/null; sleep 1
[ "$(q -c "SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL" </dev/null)" = 0 ] || { echo "The access rules have an error"; exit 1; }
q -c "SELECT 'rule: '||type||' '||array_to_string(database,',')||' '||array_to_string(user_name,',')||' '||coalesce(address,'')||' '||auth_method FROM pg_hba_file_rules" -c "SHOW ssl" </dev/null
echo "Done. Password: ~/pg-cdc/password, certificate for PG_CA: ~/pg-cdc/ca.txt"
