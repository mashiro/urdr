#!/bin/sh
# Check the trial mounts before fdbserver startup.
set -eu
test "$(stat -fc %T /tmp)" = overlayfs
if test "$1" = volume; then
    awk '$5=="/tmp/txn" && / - ext4 / && / rw,/ { found++ } END {exit found!=1}' /proc/self/mountinfo
    awk '$5=="/tmp/txn" {print "QUEUE_PATH",$4}' /proc/self/mountinfo
    test -z "$(ls -A /tmp/txn)"
else
    test "$1" = layer
    test ! -e /tmp/txn
fi
echo "QUEUE_MOUNT $1"
