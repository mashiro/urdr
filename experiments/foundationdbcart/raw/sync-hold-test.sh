#!/bin/sh
# Run in a fresh Linux trial container with the diagnostic sync.so.
set -eu
mkdir /tmp/data /tmp/txn
touch /dev/shm/queue
flush() {
  LD_PRELOAD=/diag/sync.so dd if=/dev/zero of="$1" bs=4096 count=1 conv=fdatasync status=none
}
flush /tmp/data/x.log
test -f /dev/shm/queue
flush /tmp/txn/logqueue-V_7-x-1.fdq
test ! -e /dev/shm/queue
flush /tmp/txn/logqueue-V_7-x-1.fdq
touch /dev/shm/wal
flush /tmp/txn/logqueue-V_7-x-1.fdq
test -f /dev/shm/wal
flush /tmp/data/x.log
test ! -e /dev/shm/wal
awk '$1=="HOLD"{ if ($4-$3<100000000) exit 1; n[$2]++ }
     END{ if (n["queue"]!=1 || n["wal"]!=1) exit 1 }' /dev/shm/syncs
test "$(grep -c ' 0 data /tmp/' /dev/shm/syncs)" = 5
