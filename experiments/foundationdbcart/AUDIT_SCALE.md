# Audit capacity on dd28d90

## Predictions and falsification criteria recorded before measurement

The 128-row FDB pages bound only the read transaction. The feed retains a
receipt, the stamped record under its packed history key and the position
under its stamp for every event. Cart heads and SKU totals grow with
distinct keys. Deleting matches later cannot reduce the initial peak.
Serialization and map growth also allocate temporary space. A million
entries at 512 MiB leave only 537 bytes each including runtime overhead.

Stream deterministic 32-character carts, ten adds per cart, real protobuf
records, stamped keys, decisions and SQL rows into the same comparison
functions. Measure a fresh Linux process per size. Start with 50k, 150k and
300k events. Stop the in-memory series before OOM if peak RSS reaches
350 MiB or the next size projects above 400 MiB. Reject the need to split
if the full million fits safely with exact comparison. Otherwise test a
disk split on the same inputs through 460k and 1M. Require peak RSS under
400 MiB, 512 MiB container limit, 90 s overall test timeout and at most
768 MiB scratch. A limit breach or incomplete comparison must fail.
Exercise substitutions, duplicates, missing rows, truncated or oversized
scratch, and multiple partitions on real stores. Synthetic timings include
generation and exclude network and database access.

## Method and decision

The original comparison maps reached 358,056 KiB RSS at 250k in the
pilot. Even using the final sweep's smaller 349,660 KiB, scaling by 1.2
projects 419,592 KiB at 300k. That exceeds the 409,600 KiB safety gate.
I substituted 250k for 300k and stopped there. The 150k result already
projected above the gate for a jump directly to 300k. These are sizing
heuristics. I did not provoke an OOM or measure an exact failure point.

The standalone audit now writes 64 temporary gob streams routed by CRC32
of the full cart ID. Hash collisions only share a file. Each partition
keeps input order. The initial pass checks global feed stamp order and
the drain boundary. Each replay builds fresh maps using the same
`comparison.accept` and `finish` methods as the in-memory control.
Every cart's entire version sequence, head, stamped raw history bytes,
successful outcomes and receipts land together. Matching consumes full
keys once. Misrouted replacements cannot satisfy the missing original.
The SQL snapshot ends before file replay. The final check compares all
SKU totals and rereads the FDB tail and cursor. The quiescent writer
assumption and outcome identification limits in [the original
report](DURABLE_AUDIT.md) still apply.

A missing encoded row, a trailing row, a decode or flush failure,
more than 32,768 feed events or 24 MiB per file, over 768 MiB encoded
in total, or more than 65,536 distinct SKUs fails the audit. Totals
remain in memory across partitions. These are limits for the cart
experiment. Skew, unusually large strings, a single hot cart or
slow storage can make other histories inconclusive. No automatic retry
or sampling substitutes for a complete run. File descriptors close
before the Go test removes its temporary directory. The directory stays
inside the disposable container so the Docker removal also covers a
test timeout or killed process. No benchmark or server path changed.

## Synthetic measurements

Full sweep (`raw/audit-scale.log`) with two CPUs, 512 MiB and no swap.
Each point is one fresh process. Both modes stream five passes in the
same order, generating ten unit AddItem events per cart, up to 768 SKUs,
ten-byte stamps, encoded decisions with placeholder fingerprints, and
independently regenerated receipts. The input contains no CreateCart
events. Both modes check the streamed receipt totals against the decoded
events. There is no simulated database latency, SQL progress or Ack here.
The in-memory mode retains the previous map strategy with the shared
comparison code. It is restricted to the synthetic test through 250k.

| Mode | Events | Seconds | Peak RSS KiB | Sampled heap KiB | Scratch bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Memory | 50,000 | 0.287 | 92,076 | 50,029 | 0 |
| Memory | 150,000 | 0.775 | 210,452 | 160,559 | 0 |
| Memory | 250,000 | 1.382 | 349,660 | 295,976 | 0 |
| Split | 50,000 | 0.372 | 54,552 | 11,812 | 27,006,602 |
| Split | 150,000 | 1.092 | 57,492 | 13,535 | 81,010,564 |
| Split | 250,000 | 1.791 | 59,780 | 17,003 | 135,014,716 |
| Split | 460,000 | 3.891 | 61,540 | 20,167 | 248,422,697 |
| Split | 1,000,000 | 9.560 | 70,996 | 29,148 | 540,043,780 |

At 250k, splitting cut peak RSS by 83% and added 0.409 s. Times include
generation, comparison, file writes and reads through validation, excluding
container launch and teardown. Linux getrusage reports process peak RSS.
HeapAlloc sampled every 10k input rows, during replay and at completion
can miss brief peaks. Encoded bytes exclude filesystem overhead. At 1M
the cgroup recorded 855 memory.max hits with zero OOM events. The cgroup
also accounts for file cache. Low process RSS alone cannot establish
container headroom. This result demonstrates a fit for this shape only.
Real FDB paging, retries and SQL streaming may exhaust the unchanged
90 s test or 30 s SQL deadline before reaching a million rows.

## Reproduction

Use a fresh checkout and the local tools, cached Go modules and existing
images listed in [the original guide](DURABLE_AUDIT.md). Run from
`experiments/foundationdbcart` with a local Docker Desktop socket and
cgroup v2. The build and synthetic sweep disable networking. Real trials
use separate internal networks. The sweep checks space before each size
and VM memory before and after. The live runner uses the existing pressure
guards. Leave at least 12 GiB free on the host. Use normal Python so the
existing resource and fault assertions are enabled.

```sh
set -eu
bash local-build.sh
python3 -B -m unittest discover -p '*_test.py'
docker run --pull=never --rm --network none --memory=512m \
  -v "$PWD/.local/check:/check:ro" urdr-fdb748 /check \
  -test.run='^Test(ReceiptIdentity|PartitionAudit)$' -test.v
bash audit-scale.sh
python3 -Bu durable_audit.py fault
rc=0
python3 -Bu durable_audit.py threshold >.local/threshold.log 2>&1 || rc=$?
test "$rc" = 99
grep -F "thresholds on metrics 'cycle_starts'" .local/threshold.log
grep -Fx 'durable OK events=200' .local/threshold.log
python3 -Bu durable_audit.py medium
```

The partition tests cover clean input, a repeated receipt, a dropped
receipt, an equal-count SKU substitution, changed history, a wrong
outcome stamp, feed ordering, truncated scratch, capacity and skew.
They check cleanup after every case. The offline Python suite passed
43 tests. The local-only scope excludes repository checks that install
dependencies or use other services.

## Real FoundationDB and PostgreSQL

Selected output (`raw/audit-scale-live.log`) from disposable single SSD
FDB clusters with PostgreSQL 19 fsync and synchronous_commit on. These
are audit container wall times, including startup and exit after load.
No million-row live run was attempted. The load cases used four VUs and
60 scheduled cycles per second on the unchanged serial application.

* With Ack blocked, the audit failed after 15.354 s. After killing and
  restarting the subscriber, replay returned the same token. One event,
  receipt and unit matched in 0.291 s with gateway zero and undercount one.
  Separate SQL mutations detected a cart replacement at constant count,
  a changed total and incorrect progress.
* The forced three-second threshold failure retained exit 99 after
  checking 200 events across 18 partitions in 0.309 s. All 560 request
  checks passed.
* The 30 s stage completed 1,800 cycles without drops. Its 5,580 checks
  passed. The audit verified 1,980 events, 180 heads and 1,800 units in
  0.367 s with 62 populated files and 1,045,890 encoded bytes. Even the
  head range exceeded one 128-row page. Exit status was zero.

Host space samples remained at 25 GiB rounded down. The minimum sampled
VM MemAvailable in the synthetic sweep was 3,283,008 KiB. No pressure
guard fired. Trial containers, networks and volumes were removed.
