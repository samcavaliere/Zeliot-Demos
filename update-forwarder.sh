#!/usr/bin/env bash
# Runs on the source VM. Replaces the forwarder with one that also answers the dashboard's Migrate button.
# Usage: ./update-forwarder.sh https://<dashboard address> [https://<second dashboard address> ...]
# Takes the bridge address and token from the running forwarder and prints neither. The old container is kept, stopped,
# as pgair-vt-forwarder-old (an earlier one is renamed, not deleted): to go back, remove the new one, rename the old one back and start it.
set -euo pipefail
[ $# -gt 0 ] || { echo "Usage: $0 https://<dashboard address> [...]"; exit 1; }
DASH=$(IFS=,; echo "$*")
F=pgair-vt-forwarder; K=pgair-vt-kafka
CTX=${FWD_CTX:-https://github.com/samcavaliere/Zeliot-Demos.git#pgair-bridge}
D=docker; $D ps >/dev/null 2>&1 || D="sudo docker"
val() { $D inspect -f '{{range .Config.Env}}{{println .}}{{end}}' $F | sed -n "s/^$1=//p"; }
BRIDGE_URL=$(val BRIDGE_URL); BRIDGE_TOKEN=$(val BRIDGE_TOKEN); BATCH_BYTES=$(val BATCH_BYTES)
[ -n "$BRIDGE_URL" ] && [ -n "$BRIDGE_TOKEN" ] || { echo "Could not read the bridge settings from $F."; exit 1; }
for d in "$@"; do
  state=$(curl -sf -m 20 "${d%/}/api/request" || echo unreachable)
  case "$state" in
    unreachable) echo "The dashboard did not answer at ${d%/}/api/request. Nothing was changed."; exit 1;;
    *'"preparing"'*|*'"wiping"'*|*'"running"'*) echo "A migration is running. Try again when it is finished. Nothing was changed."; exit 1;;
  esac
done
NET=$($D inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' $K)
PG=$($D ps --filter "network=$NET" --filter label=com.docker.compose.service=postgres --format '{{.Names}}' | head -1)
[ -n "$PG" ] || { echo "Postgres is not running on network $NET. Nothing was changed."; exit 1; }
$D build -q -t pgair-forwarder:live -f forwarder/Dockerfile "$CTX" >/dev/null
$D stop $F >/dev/null; $D rename $F-old "$F-$(date +%Y%m%d-%H%M%S)" >/dev/null 2>&1 || true; $D rename $F $F-old; $D update --restart=no $F-old >/dev/null
umask 077; E=$(mktemp); trap 'rm -f "$E"' EXIT
printf '%s\n' "SRC_BROKERS=$K:9092" "BRIDGE_URL=$BRIDGE_URL" "BRIDGE_TOKEN=$BRIDGE_TOKEN" "BATCH_BYTES=${BATCH_BYTES:-800000}" \
  "DASHBOARD_URL=$DASH" "CONNECT_URL=http://pgair-vt-connect:8083" "POSTGRES_DSN=postgres://postgres:postgres@$PG:5432/postgres_air" > "$E"
$D run -d --name $F --network "$NET" --restart unless-stopped --env-file "$E" pgair-forwarder:live >/dev/null
sleep 12; $D logs $F 2>&1 | tail -5 | sed -E 's#https?://[^" ]+#<address>#g'
