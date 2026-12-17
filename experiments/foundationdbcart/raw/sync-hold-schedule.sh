#!/bin/sh
# Start once just before the capacity driver in a disposable container.
set -eu
for order in "queue wal sham" "wal sham queue" "sham queue wal" \
             "queue sham wal" "sham wal queue" "wal queue sham"; do
    sleep 16
    for kind in $order; do
        echo "MARK $kind $(date +%s%6N)"
        touch "/dev/shm/$kind"
        sleep 11
    done
    sleep 1
done
