# Start required outcome reads alongside the head

Losing a prefix can leave every subsequent write paying two serialized
reads. If an existing cart has no entry in this process, issue both
conflict-tracked reads immediately. The in-memory check only schedules
work. It cannot authorize skipping a read. Always consume the outcome
once requested, even if a concurrent confirmation has filled the prefix.
The normal durable count check remains mandatory for every skipped
lookup. First proposals at version zero keep the existing head probe.
No durable state, recovery or cross-cell coordination changes.

Exercise a cold and a warm cart in the same transaction, replay after
a peer write, and a mismatched payload. For the workload, set a limit
of 16,384 decisions in each process. This exactly fits creation and
forces normal eviction at the beginning of appends. Preserve the App
snapshot cache so this isolates membership loss from a full process
restart. Expect no durable outcome probes to be omitted for these
streams after eviction. Compare serial and concurrent reads in both
orders. Count early reads, retries, appends, ACKs and tail latency.

Use the [read hint settings](HYBRID_HINT.md) including HYBRID_HINT=1,
HYBRID_COMPACT_SQL=1 and HYBRID_SQL_STATS=1. Keep the group maximum
at eight. Early counts include all attempts on both processes.

```sh
export HYBRID_DURATION=medium
for policy in parallel cold cold parallel; do
  HYBRID_PRESSURE=$policy ../../bin/fleet-lock bash hybrid.sh
done
```

A and D submit outcome reads early. B and C wait for the head before
issuing them. The first group per peer can still hit its local index.
The timing definitions match the read hint trial.

| Trial | Hints | Packets | Extra attempts | Appends/s | Late/s | ACK/s | p95 | p99 | Read | Commit | Peak | Final |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-cold-a.txt`) | 38962 | 40060 | 521 | 22693 | 21270 | 22693 | 22.66 | 33.60 | 4.63 | 4.88 | 29 | 3 |
| B (`raw/hybrid-cold-b.txt`) | 39479 | 40993 | 631 | 22190 | 20703 | 22190 | 23.02 | 75.29 | 5.19 | 4.62 | 38 | 7 |
| C (`raw/hybrid-cold-c.txt`) | 39446 | 41069 | 705 | 19137 | 18780 | 19137 | 26.69 | 42.28 | 6.15 | 5.25 | 111 | 3 |
| D (`raw/hybrid-cold-d.txt`) | 38756 | 39900 | 436 | 21702 | 19284 | 21702 | 41.11 | 86.05 | 4.91 | 5.05 | 42 | 1 |

Both orders improved wall throughput. Pooling equal work over elapsed
time gives 22,186 vs 20,551 appends/s (+8.0%) and 20,228 vs 19,695/s
in the last four blocks (+2.7%). Mean read time fell from 5.67 to
4.77 ms while commit stayed near 4.97 ms. A and D issued 261,801 and
261,662 early reads. Total skipped probes including creations were
32,664, 32,639, 32,692 and 32,692 respectively. Each peer ended with
an empty index. Physical storage reads were 14.7–15.1 MiB per run.

D had the highest block p95 and p99 and fell below 20,000/s late.
Keep this as a scheduling option for cold prefixes. No tail-latency
improvement or steady minimum follows from these short trials.
All four verified 294,912 SQL rows each, drained delivery, rebuilt
history, passed the FDB audit and checked final subscriber positions.
