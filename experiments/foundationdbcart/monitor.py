"""One-second cumulative CPU ticks and physical block sector counters."""
import glob
import json
import time


while True:
    cpu = list(map(int, open('/proc/stat').readline().split()[1:9]))
    disks = [line.split() for line in open('/proc/diskstats')]
    ticks = {}
    for path in glob.glob('/proc/[0-9]*/stat'):
        try:
            fields = open(path).read().split()
            label = fields[1][1:-1]
            if label in ('fdbserver', 'postgres', 'positions', 'gateway', 'systemtest'):
                ticks[label] = ticks.get(label, 0) + int(fields[13]) + int(fields[14])
        except (OSError, ValueError):
            continue
    print(json.dumps([time.time(), cpu, ticks, {r[2]: [int(r[5]), int(r[9]), int(r[12])]
          for r in disks if r[2].startswith('nvme') and 'p' not in r[2]}]))
    time.sleep(1)
