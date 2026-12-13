#!/usr/bin/env bash
set -euo pipefail
mapfile -t ips <<< "$SKYPILOT_NODE_IPS"
export ADDR="${ips[SKYPILOT_NODE_RANK]}:8080"
# Let one replica create the initial schema before starting the others.
if (( SKYPILOT_NODE_RANK > 0 )); then
    until curl --max-time 2 -s -o /dev/null "http://${ips[0]}:8080/"; do
        if (( SECONDS > 900 )); then exit 1; fi
        sleep 1
    done
fi
read -ra hosts <<< "$DB_IPS"
url() {
    printf 'postgres://postgres@%s:55432/%s?sslmode=disable&pool_max_conns=%s' "$1" "$2" "$POOL_SIZE"
}
LOAD_DIRECTORY_URL=$(url "${hosts[0]}" directory)
REPORT_URL=$(url "${hosts[0]}" reports)
events=()
for host in "${hosts[@]}"; do events+=("$(url "$host" events)"); done
export LOAD_DIRECTORY_URL REPORT_URL LOAD_EVENT_URLS="${events[*]}"
chmod +x load
export OTEL_RESOURCE_ATTRIBUTES="service.instance.id=app-$SKYPILOT_NODE_RANK"
exec ./load
