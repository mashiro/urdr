#!/usr/bin/env bash
set -euo pipefail
mapfile -t ips <<< "$SKYPILOT_NODE_IPS"
host=${ips[SKYPILOT_NODE_RANK]}
tmp=$(mktemp -d)
export PGDATA="$tmp/data" PGHOST="$tmp" PGPORT=55432 PGUSER=postgres
trap 'pg_ctl -m fast -w stop || true' EXIT
initdb --locale=C -E UTF8 -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(printf '%s\n' "$PGPASSWORD")
# Restrict password-authenticated clients to the private network.
echo 'host all postgres samenet scram-sha-256' >> "$PGDATA/pg_hba.conf"
unset PGPASSWORD
pg_ctl -l "$tmp/postgres.log" -o "-k $tmp -p $PGPORT -h $host -c max_connections=$MAX_CONNECTIONS" -w start || {
    cat "$tmp/postgres.log" >&2
    exit 1
}
if [[ "$SKYPILOT_NODE_RANK" == 0 ]]; then
    createdb directory
    createdb reports
fi
createdb events
echo "PostgreSQL ready on $host"
trap 'exit 0' TERM
while pg_ctl status >/dev/null; do sleep 3; done
tail -100 "$tmp/postgres.log" >&2
exit 1
