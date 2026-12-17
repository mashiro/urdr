#!/bin/bash
# Run under lock.py with a new suffix.
set -euo pipefail
test -f "$LOAD_LOCK"
test ! -e "raw/profile-$1.monitor"
test ! -e "raw/profile-$1.log"
mkdir -p .local
mkdir .local/profile
cleanup(){
  chmod -R u+w .local/profile
  find .local/profile -depth -delete
}
trap cleanup EXIT
python3 -B rotation.py watch
python3 -B first_overlay.py scripts .local/profile
export HISTORY_MODE=settled SUBSCRIBER_PAIRS=1 PULL_PAIRS=1
bash .local/profile/run.sh "$1" history
