#!/usr/bin/env bash
set -euo pipefail
export GENERATOR="$SKYPILOT_NODE_RANK"
python3 ready.py
date +%s.%N > "$HOME/urdr-results/start.txt"
exec k6 run -q -e "GENERATOR=$GENERATOR" -e "APP_IPS=$APP_IPS" -e "MODE=$MODE" -e "VUS=$VUS" -e "DURATION=$DURATION" -e "COMMAND_IDS=$COMMAND_IDS" cart.js
