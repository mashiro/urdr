#!/bin/bash
set -eu
: "${LOAD_LOCK:?set the shared lock path}"
mkdir -p raw
for run in "$@"; do
    python3 lock.py python3 run.py "${run%-*}" 60s > "raw/$run.log" 2>&1
done
