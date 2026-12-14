#!/usr/bin/env bash
set -euo pipefail
export GENERATOR="$SKYPILOT_NODE_RANK"
output=()
if [[ -n ${HOST_OTLP:-} ]]; then
    export K6_OTEL_SERVICE_NAME=urdr-k6
    export K6_OTEL_GRPC_EXPORTER_ENDPOINT="$HOST_OTLP"
    export K6_OTEL_GRPC_EXPORTER_INSECURE=true
    export K6_OTEL_EXPORT_INTERVAL=1s
    output=(--out opentelemetry --tag "generator=$GENERATOR")
fi
python3 ready.py
date +%s.%N > "$HOME/urdr-results/start.txt"
exec k6 run -q "${output[@]}" -e "GENERATOR=$GENERATOR" -e "APP_IPS=$APP_IPS" \
    -e "MODE=$MODE" -e "VUS=$VUS" -e "DURATION=$DURATION" -e "COMMAND_IDS=$COMMAND_IDS" cart.js
