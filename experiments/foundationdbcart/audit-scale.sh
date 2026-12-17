#!/bin/bash
# One network-disabled Linux process per point. Only the test binary is mounted.
set -euo pipefail
for mode in memory split; do
  sizes=(50000 150000 250000)
  if [[ $mode == split ]]; then
    sizes+=(460000 1000000)
  fi
  for n in "${sizes[@]}"; do
    python3 -B -c 'import local_commit; local_commit.space()'
    docker run --pull=never --network none --rm --memory=512m --memory-swap=512m --cpus=2 \
      -e AUDIT_N="$n" -e AUDIT_MODE="$mode" -v "$PWD/.local/check:/check:ro" \
      urdr-fdb748 sh -ec '
      guard() {
        grep MemAvailable /proc/meminfo
        grep full /proc/pressure/memory
        awk "/MemAvailable/ {exit (\$2 < 524288)}" /proc/meminfo
        awk "/full/ {split(\$2,a,\"=\");exit (a[2]+0 >= 10)}" /proc/pressure/memory
      }
      guard
      test "$(cat /sys/fs/cgroup/memory.max)" = 536870912
      test "$(cat /sys/fs/cgroup/memory.swap.max)" = 0
      /check -test.run=^TestSyntheticAudit$ -test.v -test.timeout=90s
      cat /sys/fs/cgroup/memory.events
      guard'
  done
done
