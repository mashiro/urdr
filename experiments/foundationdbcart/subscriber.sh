#!/bin/bash
# Run through lock.py with a fresh suffix.
set -euo pipefail
test -f "$LOAD_LOCK"
test ! -e .local/profile
test ! -e "raw/profile-$1.monitor"
test ! -e "raw/profile-$1.log"
cleanup(){
  if [[ -d .local/profile ]]; then
    chmod -R u+w .local/profile
    find .local/profile -depth -delete
  fi
}
trap cleanup EXIT
python3 -B rotation.py watch
export HISTORY_MODE=settled SUBSCRIBER_PAIRS=1
case "$2" in
  race) bash dense-profile.sh "$1" subscriber-race ;;
  pair) PULL_PAIRS=1 bash dense-profile.sh "$1" history ;;
  wake) WAKE_PAIRS=1 bash dense-profile.sh "$1" history ;;
  lanes) LANE_PAIRS=1 EVENT_PAIRS=1 bash dense-profile.sh "$1" history ;;
  campaign) EVENT_PAIRS=1 bash dense-profile.sh "$1" history ;;
  *) exit 1 ;;
esac
