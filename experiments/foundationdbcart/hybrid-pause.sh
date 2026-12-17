#!/bin/bash
# Run in the FDB container. Signal only the two children of this shell.
hold_pair() (
  set -eu
  trap 'kill -CONT "$1" "$2"' EXIT
  kill -STOP "$1" "$2"
  for pid in "$1" "$2"; do
    for _ in {1..100}; do
      if grep -q '^State:[[:space:]]*T' "/proc/$pid/status"; then break; fi
      sleep 0.01
    done
    grep -q '^State:[[:space:]]*T' "/proc/$pid/status"
  done
  start=$(date +%s%6N)
  sleep 3
  echo "OUTAGE $start $(date +%s%6N)"
)
