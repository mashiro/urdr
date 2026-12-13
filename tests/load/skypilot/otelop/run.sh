#!/usr/bin/env bash
set -euo pipefail
mapfile -t ips <<< "$SKYPILOT_NODE_IPS"
exec otelop start --foreground --http 127.0.0.1:4319 \
    --otlp-grpc "${ips[0]}:4317" --otlp-http 127.0.0.1:4318 \
    --storage-path "$HOME/urdr-results/otelop.duckdb" --storage-memory-limit 2GB
