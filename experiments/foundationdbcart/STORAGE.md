# Local FoundationDB storage and delivery trial

This is a private measurement path. The generated AddItem command runs
inside the HTTP writer with an FDB client. The two Gateway processes
serve the subscriber. Both paths call the same layout 4 transaction
code. The first-write overlay makes a version-zero proposal for a new
cart and still checks the stream head and durable command outcome.
A replay or stale proposal must use the existing recovery path.
The public Go API, PostgreSQL adapter and Fleet deployment are unchanged.

## Reproduce

Use the [offline prerequisites](STAMPED.md), the cached FDB 7.4.8
arm64 image with RocksDB support, PostgreSQL 19, and the existing host
load lock. Run from this directory on a quiet host. Each invocation
creates and removes isolated containers. No existing cluster is opened.
Use the same binaries for the comparison. The first-write build runs
the stamped race suite against a disposable FDB.

```sh
../../bin/fleet-lock bash stamped.sh build
../../bin/fleet-lock bash first-write.sh
../../bin/fleet-lock bash stamped.sh burst-built
FDB_ENGINE=ssd FDB_WIDE_PULL=0 ../../bin/fleet-lock bash stamped.sh burst-built
RATE=6400 FDB_SAMPLE=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

Both new modes use a single unreplicated SSD FDB server with a 4 GiB
process limit, a 512 MiB cache setting and a 5 GiB, five-CPU container.
The PostgreSQL projection has a separate container and synchronous
commit. Each trial uses 64 shards, two subscriber workers, the windowed
Pull probe, pipelined SQL and an independent auditor. The workload
creates a fresh cart for each command using the existing scattered
ID permutation, one command ID and two units per event. No ID sorting.
Seed 65,536 events first. Telemetry export is disabled.

- `burst-built` drives 64 closed-loop clients for 160,000 additional
  commands. HTTP rate includes all replies. Outstanding counts are
  sampled after the last reply. Settlement starts at the first request
  and ends when every event has been acknowledged, polled every 200 ms.
  The separate final audit checks receipts, totals, stored commands,
  log, history and exact checkpoints. The script requires a BURST row.
- `direct-built` uses the existing scheduled driver and capacity audit.
  It measures scheduled arrival to completion, including dispatch delay.
  The first 10 seconds warm the client and the next 40 are measured.
- The new modes select `FDB_ENGINE=ssd-rocksdb-v1` and
  `FDB_WIDE_PULL=1`. Set either independently to `ssd` or `0` to
  isolate its effect. The original modes retain their existing defaults.
  The engine option is used only when creating a new local cluster.

## Why change both

The previous 32-record path spent 8.83 ms on Pull, 1.45 ms on decode
and apply including SQL and 5.97 ms on ACK per successful nonempty
batch during a live write burst. Both RPCs use FDB transactions. Each
worker waits for an entire cycle before starting the next. Wide pulls
allow up to 256 small records from one shard per grant. A short queue
returns immediately. The reader caps the stored payload budget for
additional rows at 2 MiB. Protobuf framing and positions add overhead.
History reads retain 32 rows. Audits still verify exact complete pages.
An expired grant pins both endpoints and its count even after switching
off wide pulls. Upgrade all readers before enabling this setting. Drain
outstanding wide grants before reverting to an older binary.

Larger batches can increase work on redelivery. Commit application
receipts and effects before ACK and deduplicate by stable event identity.
A hot stream still serializes on its head. The trial does not change
shard ownership, cell recovery, replication or access control. The
single server still shares CPU and storage across all roles. Do not
apply this setup to a live cluster or infer production readiness from
local results. Real adoption requires testing the target engine version,
replication, sustained compaction, restart and recovery at the intended
scale. There is no in-place migration here.

## Diagnostic comparison

The local trial used the same 400,000 unsorted commands for each
storage engine at 64 concurrent writers without HTTP or delivery.
Require more than twice the final 100k rate and at least 70% fewer
guest write bytes than ssd-2. Compare cumulative FDB logical bytes
and outstanding storage queues after the final audit and 16 seconds
of idle. Linux process counters are guest I/O and include background
work. They cannot predict physical SSD IOPS or later compaction.

| Engine | Overall/s | Last 100k/s | Logical MB | Guest write MiB | Last 100k mean commit and stamp ms |
|---|---:|---:|---:|---:|---:|
| ssd-2 | 7,353 | 5,437 | 196.45 | 13,454 | 7.65 |
| ssd-redwood-1 | 9,593 | 7,724 | 196.45 | 7,013 | 5.66 |
| ssd-rocksdb-v1 | 11,931 | 10,927 | 196.45 | 709 | 3.13 |

The last column includes client scheduling from the end of the
transaction callback through versionstamp resolution. No extra callback
attempts were counted. The RocksDB trial reduced guest write bytes by
94.7% but increased guest reads from about 0.01 to 174 MiB. All three
audited 400,000 events. The final-rate ratio of 2.01 is close to the
criterion and comes from a single pair.

The instrumented HTTP comparison required fewer than 16,000 pending
ACKs at HTTP completion, faster settlement and a matching final audit.
Each row confirmed 225,536 events and 451,072 units. The observer
received an average of 78 records per call with both changes enabled.
The four arms were run separately in the order shown.

| Engine | Pull limit | HTTP/s | p95 ms | p99 ms | Pending | All ACKs s | Guest FDB write MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| ssd-2 | 32 | 8,016 | 15.51 | 53.89 | 79,178 | 29.11 | 5,536 |
| ssd-rocksdb-v1 | 256 | 10,776 | 9.25 | 26.07 | 2,305 | 15.10 | 265 |
| ssd-2 | 256 | 7,689 | 16.43 | 56.83 | 2,182 | 21.26 | 5,518 |
| ssd-rocksdb-v1 | 32 | 11,207 | 8.81 | 25.60 | 86,176 | 20.61 | 278 |

See diagnostic samples (`raw/storage-local.jsonl`). Each isolated block
lists rate, callback retries, setup, read version, remaining reads,
mutation staging and completion in milliseconds for 100,000 commands.
Live rows list count, HTTP/s, p95 and p99 in milliseconds and pending
ACKs. The rate is a finite burst average. Timing and storage probes
were temporary. Reproduction above uses the regular binaries without
those probes.

## Confirmation without the diagnostic probes

The new modes reproduced the direction of both changes on fresh
clusters, running the combined configuration first and the baseline
second. Both confirmed all 225,536 events with zero invalid, lost or
unconfirmed commands. Settlement includes HTTP time.

| Engine | Pull limit | HTTP/s | p95 ms | p99 ms | Pending | All ACKs s | Settled events/s excluding seed |
|---|---:|---:|---:|---:|---:|---:|---:|
| ssd-rocksdb-v1 | 256 | 10,928 | 9.14 | 25.80 | 2,508 | 14.84 | 10,779 |
| ssd-2 | 32 | 7,511 | 16.65 | 58.10 | 83,674 | 31.22 | 5,124 |

In this pair HTTP throughput improved by 45.5% and settlement time
fell by 52.5%. The storage change alone left more pending deliveries
in the diagnostic burst. The wider grant alone did little for HTTP.

The scheduled confirmation required both HTTP and ACK rates to reach
99% of 6,400/s with no skips, errors or sustained backlog growth and
a clean audit. All 64,000 warmup and 256,000 measured commands succeeded.
255,987 measured replies arrived in the window (6,399.7/s), with the
remaining 13 arriving after it. ACKs advanced from 128,647 to 378,463
between 10.004 and 49.003 seconds (6,405.7/s including earlier backlog).
Mean outstanding events by ten-second interval were 748, 1,823, 1,081
and 970, peaking at 3,285. The first fully drained sample arrived
208 ms after the planned end. All 385,536 events including the seed
matched SQL receipts, 771,072 units and final ACKs.

Scheduled p95 and p99 were 38.66 and 61.06 ms. Ten-second p99 rose
from 44.19 to 90.56 ms across the measured window. This short trial
meets the throughput criterion. It leaves tail stability under longer
writes open. Neither the offered rate nor the closed-loop burst
establishes maximum sustainable throughput. See the selected raw
output (`raw/storage-check.log`) for all three confirmations.

The stamped race suite passed on both engines, including grant expiry,
stale ACK, wide payloads and replay. In a separate single-command
RocksDB smoke test, run TestStampedDirectReplay, capture the eight
matching user rows with fdbcli, kill the FDB server with SIGKILL and
restart it on the same directory. All eight rows matched byte for byte
in the sorted CLI output before executing the test again. Replay passed.
This exercises a process restart on one host only.

See [repeated writes and range verification](TAILS.md) for longer trials.
