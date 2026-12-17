#!/bin/bash
# Run under lock.py. Keep the guard and the scored run in one critical section.
set -euo pipefail
test ! -e .local/profile
test ! -e "raw/profile-$1.monitor"
python3 -B rotation.py watch
export HISTORY_MODE=settled EVENT_PAIRS=1
# Verify the built executable before creating any databases.
sed '/^  source .\/history.sh/i\
  docker exec "$id" sha256sum /out/test | cmp - <(head -1 raw/profile-event.log)
' dense-profile.sh | bash -s -- "$1" history
