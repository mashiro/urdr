# Keeping one event body

## Plan before comparison

Compare the [stamped](STAMPED.md) control against a fresh domain with
the event body only in the ordered log. Retain the stream history key
as a versionstamp and SHA-256 digest. Keep the two access paths, durable
outcomes, stream head, count, page size, independent audit, Passed and
SQL/ACK checks. A missing, swapped or changed log row must fail history
reads. Never treat an old domain as the new format.

Use [the compact first-write configuration](SATURATION.md) at 1,536/s
in A B B A order. Compare FDB write bytes per committed event, write
operations, HTTP/s, p95, p99, ACK/s and peak backlog. Require at least
10% fewer logical bytes in both orders, no errors, skips or slow dispatch,
complete audits, at least 99% HTTP and ACK rates and no more than 10%
regression in either tail for a recommendation. Report reads separately
on real existing streams for pages of one and 32 events. A leaner
history can add a round trip. Reject a general recommendation if either
read p95 regresses by over 10% in both orders. No extrapolation from
logical bytes to physical IOPS.

## Format and failure handling

Set FDB_INDEX=1 with FDB_STAMPED=1 for every process in a new
experimental domain. Layout 5 replaces only the second serialized
ClusterRecord. The history value stores the 10-byte commit stamp,
2-byte ordinal and 32-byte digest of the original log bytes. The
transaction still mutates five keys for a fresh AddItem. The head,
command outcome, atomic count and two access paths have separate
purposes. Neither switching layouts in place nor mixing versions
is supported. Keep existing databases on layout 4. A migration would
require a separate verified rebuild with writes stopped, preserving
tokens, outcomes and subscriber state before cutover.

ReadHistory and the history page inside LookupDecision fetch all log
rows in a page concurrently at the same read version as the index.
They check each digest, stream ID, version and envelope. Pull still
scans just the ordered log. Passed verifies the requested target
against the exact history entry. The auditor and settled SQL/ACK
checks compare the index digest to a fresh digest of the log. A proven
mismatch still fences delivery, and live delivery still depends on the
same time-limited audit as layout 4. A digest detects a mismatch but
cannot restore an event. Loss of the log body now requires a backup or
replica for recovery. A corrupt index can also prevent history reads.
This change adds no hot-stream concurrency, cell failover or capacity
isolation. Additional readers can increase random reads on the log.

## Reproduction

Follow the [offline prerequisites and shared lock](SATURATION.md).
Use a fresh temporary FDB for every test binary. Run from this directory.

```sh
bash owner-test.sh
bash stamped.sh build
bash first-write.sh
bash index-reads.sh
```

The race suite includes the one-command footprint, replay after a
lost reply, multiple history pages, incompatible format rejection,
malformed and redirected index entries, an altered or missing body and
the delivery fence. TestIndexReads calls the Gateway directly against
real FDB, without HTTP. Each arm seeds 128 streams of 32 records with
96-byte event payloads and performs 128 warm and 1,024 timed calls
per page length. The output fields are arm, records, samples, p50,
p95 and p99 in nanoseconds.

For the full write comparison, use one new log per invocation after the
shared VM has passed admission. The initial admission attempt stopped
before any workload at 5.17% full memory PSI. Repeat the read test
on a fresh database and retry admission after the regression suite.

```sh
export FDB_COMPACT=1 FDB_FIRST_WRITE=1 RATE=1536
export FDB_SAMPLE=1 FDB_PULL_WINDOW=1 FDB_SQL_SET=1
export FDB_SUBSCRIBER_WORKERS=2 FDB_WRITER_POOL=1 FDB_PULL_GATE=1
python3 -B -c 'import rotation; rotation.watch()'
for index in 0 1 1 0; do
  FDB_INDEX=$index bash stamped.sh stamped-built || break
done
```

## Single command and history results

Direct FDB measurements (`raw/index-reads.log`) count five application
keys in either layout. Their combined key and value lengths fell from
493 to 442 bytes (10.3%) for one fresh generated cart command. The
history value fell from 95 to 44 bytes. This counts neither transaction
log overhead nor disk blocks. For a serialized record of length N the
saving is N minus 32 bytes, so records smaller than 32 bytes grow.

Each row below is a separate run against a disposable local FDB.
Times are milliseconds in execution order within each block.

| Block | Layout | One p50 | One p95 | 32 p50 | 32 p95 |
|---|---|---:|---:|---:|---:|
| 1 | copyA | 0.300 | 0.615 | 0.405 | 0.542 |
| 1 | idxA | 0.388 | 0.584 | 0.568 | 1.135 |
| 1 | idxB | 0.292 | 0.405 | 0.592 | 0.937 |
| 1 | copyB | 0.292 | 0.418 | 1.051 | 3.175 |
| 2 | copyA | 0.293 | 0.317 | 0.405 | 0.483 |
| 2 | idxA | 0.390 | 0.661 | 0.588 | 1.091 |
| 2 | idxB | 0.384 | 0.410 | 0.593 | 0.967 |
| 2 | copyB | 0.292 | 0.392 | 0.419 | 1.013 |

One slow final control in block 1 reverses the 32-record comparison.
In block 2 median latency increases in both pairs for both page sizes.
The index adds one read phase even with all lookups issued together.
The tails are noisy.

## Sustained fresh commands

Samples and durable checks (`raw/index-local.jsonl`) use the same units
as SATURATION.md. Ops and bytes are FDB workload counter differences
near seconds 10 and 49 divided by their timestamp difference and the
driver's in-window committed event rate. These include delivery work.
Stored is the last sampled storage process stored_bytes. PSI is maximum
VM full memory pressure avg10 in percent. Slow includes warmup.
CPU is aggregate cores. Peak is the largest sampled ACK backlog.

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Ops/event | Bytes/event | CPU | Stored | PSI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| copyA-1536 | 1535.98 | 1536.67 | 9.21 | 16.86 | 0 | 469 | 0.2 | 5.69 | 650.19 | 1.67 | 64126000 | 1.12 |
| idxA-1536 | 1535.9 | 1536.42 | 8.17 | 15.4 | 0 | 270 | 0.21 | 5.69 | 598.6 | 1.66 | 57337750 | 0.54 |
| idxB-1536 | 1535.98 | 1535.58 | 7.76 | 13.59 | 0 | 316 | 0.21 | 5.72 | 606.46 | 1.63 | 56320250 | 0.41 |
| copyB-1536 | 1535.8 | 1533.57 | 8.33 | 16.78 | 0 | 377 | 0.21 | 5.71 | 655.34 | 1.64 | 64731750 | 0.21 |

Both orders saved logical bytes (7.9% and 7.5%), short of the 10%
criterion. The write operation rate per event was effectively unchanged.
HTTP p95 fell 11% and 7%, p99 fell 9% and 19%. The fixed offer does
not establish higher capacity. All four runs completed 76,800 live
commands each with no skips, errors or slow dispatches. Each reconciled
142,336 events including the seed, 284,672 units and all ACKs.

The idxA log shows two completed background scans before load and none
during it. The auditor was alive at exit and the prior 90-second fence
covered the run. We cannot confirm a third scan completed. The other
three logs show a third completion around second 23. Differences in
audit work could affect the first pair's latency. The reverse pair
has matching scan counts and also misses the write savings target.
The separate final reconciliation passed in all four runs.

Keep layout 4 as the default stamped experiment. For these small events
the measured write savings alone do not justify the read cost and loss
of the second recoverable body. Larger payloads could change this tradeoff.
No replicated or EBS trial was run. Reducing physical IOPS remains
unproven. This experiment does not change the public store interface.
