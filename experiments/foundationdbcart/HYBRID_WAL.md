# Checkpoint frequency on the history copy

Repeat the [56-block joined trial](HYBRID_ADVANCE.md) on a fresh
database. Change only the SQL replica's max_wal_size to 4GB. Keep
the default fsync, synchronous commit and full-page writes. Capture
PostgreSQL checkpoint messages and the timestamps of each block's
lag from Docker. Do not issue queries during load. Compare the peak
lag and combined save time against the original checkpoint windows,
including blocks 34 and 38. Count every block below 20,000/s.
Repeat the control to check whether the original stalls recur.
The larger allowance may defer a checkpoint beyond this window.
That can help identify a source of pauses but does not establish
a persistent speedup. It can consume more disk and lengthen recovery.
No application, gateway, grant, proof or schema changes.

Run from experiments/foundationdbcart. For the larger trigger append
`-c max_wal_size=4GB` to the PostgreSQL command after
`-c shared_buffers=128MB` in an isolated copy of hybrid.sh in this
same directory. Leave that command unchanged for each control.
The recorded trial used an equivalent shell function to append only
this argument pair to the disposable PostgreSQL container. Capture
only this run's PostgreSQL checkpoint lines with docker logs and its
driver LAG lines with docker logs --timestamps before cleanup.

```sh
export HYBRID_APP=1 HYBRID_PROPOSE=all HYBRID_BULK=1 HYBRID_RECENT=1
export HYBRID_POOL=1 HYBRID_SWEEP=wide HYBRID_DURATION=minute
export HYBRID_CPU=5 HYBRID_ROLES=1 HYBRID_GATEWAYS=2 FDB_WHOLE_KEY=0
export HYBRID_SMALL_HEAD=1 HYBRID_VECTOR=1 HYBRID_PACKET=1 HYBRID_INGRESS=1
export HYBRID_JOINED=1 HYBRID_OPAQUE=1 HYBRID_COMMAND_FIRST=0
export HYBRID_SHORT_KEYS=1 HYBRID_DECISION_INDEX=1 HYBRID_ADVANCE=1
../../bin/fleet-lock bash hybrid.sh
```

## The long screen

The first 4GB attempt (`raw/hybrid-wal-large-failure.txt`) failed.
Its PostgreSQL container started with shared_buffers=128MB and
max_wal_size=4GB. Its log showed no WAL checkpoints before cleanup.
The first eight blocks already fell to 21,330/s during writes
vs 28,362/s in the prior control. ACKs stopped after 1,634,597
events. At block 48 cumulative measured creation and append time
was 88.032 s, with six pending rows. By block 49 it was 90.057 s,
with 3,803 pending. No further ACK succeeded. The delivery error
reported an inconsistent stored prefix. The same error was also
used for the 90-second audit expiry. Timing strongly suggests expiry
but the original error is ambiguous. Do not compare this trial as
a completed run. Keep both safety checks and give an expired audit
a distinct diagnostic.

The repeated default control (`raw/hybrid-wal-repeat-failure.txt`)
failed with the same diagnostic at 1,656,387 ACKs. Block 49 ended
at 88.784 measured seconds with 34 outstanding. Block 50 ended at
90.587 with 14,781 pending and ACKs stopped. A separate test advances
the gateway clock exactly to the deadline with a valid active grant.
It reproduced that error against an intact FDB log. The terminal
diagnostic in these two runs cannot prove the precise cause. The
partial timestamps and SQL messages (`raw/hybrid-wal-repeat-pg.txt`)
show a separate lag spike of 25,767 at block 30 during a WAL checkpoint.

## Matched 40-block comparison

Use the same settings with HYBRID_DURATION=sustained (40 blocks)
for both arms to stay within the existing fence on this host.
Run default then 4GB. Compare only verified trials. The shorter
workload is an independent diagnostic and cannot replace either
failed 56-block result.

Each row uses 1,310,720 AddItem calls after 32,768 creations.
Rates use the elapsed time across all append block boundaries.
ACK/s excludes the final drain. The two latency columns are the
largest per-block HTTP p95 and p99 in milliseconds. Pending counts
are samples at block boundaries and may miss shorter excursions.

| Trigger | HTTP/s | ACK/s | Last 8/s | Blocks below 20k | Worst/s | p95 | p99 | Peak pending | Final pending |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default (`raw/hybrid-wal40-normal.txt`) | 20,280 | 20,279 | 19,657 | 17 | 15,197 | 34.80 | 55.12 | 215 | 58 |
| 4GB (`raw/hybrid-wal40-high.txt`) | 20,416 | 20,416 | 17,628 | 14 | 13,351 | 35.20 | 134.34 | 33,089 | 17 |

Both drained, counted 1,343,488 matching SQL rows by event kind and
passed history, audit and checkpoint checks. The default log (`raw/hybrid-wal40-normal-pg.txt`)
shows two WAL checkpoint starts 22 seconds apart. The 4GB log (`raw/hybrid-wal40-high-pg.txt`)
has no matching checkpoint lines. Both command lines were confirmed
by container inspection. During block 31 the four copy workers spent
a combined 1.936 s saving in 1.643 s elapsed under the default and
5.143 s in 1.437 s elapsed with 4GB. The latter acknowledged 9,984
rows in that block and 61,696 in the next. Saving includes the local
tail update. These totals cannot isolate a particular PostgreSQL wait.

A WAL checkpoint is not required to reproduce a large pause. The
0.7% average difference in one pair does not justify increasing the
trigger. Keep the default. Test narrower SQL keys and measure physical
index and WAL bytes. The 40-block rates are not evidence of indefinite
operation with the one initial audit used in this experiment.
