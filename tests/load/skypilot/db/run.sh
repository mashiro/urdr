#!/usr/bin/env bash
set -euo pipefail
mapfile -t ips <<< "$SKYPILOT_NODE_IPS"
host=${ips[SKYPILOT_NODE_RANK]}
export PGDATA="$HOME/data"
initdb --locale=C -E UTF8 -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(printf '%s\n' "$PGPASSWORD")
# Restrict password-authenticated clients to the private network.
echo 'host all postgres samenet scram-sha-256' >> "$PGDATA/pg_hba.conf"
unset PGPASSWORD
exec postgres -k "$PGHOST" -p 55432 -h "$host" -c "max_connections=$MAX_CONNECTIONS"
