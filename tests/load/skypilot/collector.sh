#!/usr/bin/env bash
# Run the core Collector on the host so host_metrics sees the node's devices.
set -euo pipefail
archive=otelcol_0.167.0_linux_amd64.tar.gz
curl -fsSL --retry 3 --max-time 90 -o "$archive" \
    "https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v0.167.0/$archive"
echo "e8a6ff7207221f7db70772c3eb9fdacee8d90153c8809fb34cfc2bf3037b02b2  $archive" | sha256sum -c -
tar xzf "$archive" otelcol
rm "$archive"
./otelcol validate --config=collector.yaml
