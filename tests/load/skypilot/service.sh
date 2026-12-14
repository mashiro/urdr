#!/usr/bin/env bash
# Pitchfork signals the process group and reports requested stops as successful
# even if the child failed to flush. Record only a clean foreground exit.
set -eu
trap ':' TERM INT
if [[ $1 == collector ]]; then
    host="$LOAD_ROLE-$SKYPILOT_NODE_RANK"
    env -i HOME="$HOME" PATH="$PATH" HOST_OTLP="$HOST_OTLP" \
        OTEL_RESOURCE_ATTRIBUTES="service.name=urdr-host,service.instance.id=$host,host.name=$host,urdr.load.role=$LOAD_ROLE" \
        ./otelcol --config=collector.yaml
else
    bash run.sh
fi
touch "$LOAD_OUTPUT/$1.flushed"
