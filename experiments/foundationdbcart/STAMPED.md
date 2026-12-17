# Commit-ordered Gateway trial

## Plan

Compare the default shard writers with a fresh layout that uses FDB commit
stamps, transaction ordinals, atomic event counts and independent checks.
Run AB and BA against the same local single SSD configuration as the
[combined lookup](DENSE.md#lookup-with-the-first-history-page). Use 1,280
fresh AddItem calls/s, 10 seconds warmup and 40 seconds measured, two
Gateways, the real App and PostgreSQL subscriber, with telemetry off.
Report HTTP/s, durable ACK/s, p95/p99, conflicts and backlog. Reject runs
with any failed command, missing or inconsistent SQL receipt, outcome,
copy or checkpoint. Require both pairs to improve before claiming a
repeatable latency reduction. A fixed offer does not measure saturation.

For the opt-in subscriber concurrency comparison see [Workers](WORKERS.md).

For the separate single-body layout and its read costs, see [History index](INDEX.md).

## Operation

Use only a new isolated FDB domain and source. Set `FDB_STAMPED=1` for
both Gateways, the auditor and the system test. Layout 4 rejects a dense
database and vice versa. Start one separate Gateway process with
`-audit-log` and the same domain, source, type and shard count. It
runs an audit immediately. After success wait 30 seconds for scans
taking at most 15 seconds. For longer scans reduce the wait so the
next pass starts 45 seconds after the last start or immediately if
already past that point. This reserves time for renewal without
extending the deadline. Repeated slow scans may run back to back.
See [the renewal and ACK test](RENEWAL.md). Omit write slots, batching,
stream keys and owner moves. The
default remains dense. This experiment has no production access
controls. Keep all writers and clients inside the isolated trial.

- A commit checks the stream version and saved command, stamps the log
  key, full history copy and outcome atomically and adds to a little-endian
  per-shard total. Empty decisions and replays add nothing. The reply
  uses all ten FDB stamp bytes plus the event's two-byte ordinal. Reuse
  the request ID if a reply is lost. Hot streams still contend on the
  head. Adding Gateways leaves mapping and the shared atomic add intact.
- Pull seeks past the checkpoint, takes up to 32 events by default
  or 256 in the [wide delivery trial](STORAGE.md), checks the
  envelope and stores a grant with both endpoint identities and counts.
  ACK validates the stored grant, subscriber, generation, expiry, audit
  and starting checkpoint before advancing without a history read. The
  application commits SQL receipts with effects first. Passed checks
  both copies of the exact target and compares the full position.
  Lag is total minus acknowledged events at a single read version.
- The auditor captures a total and upper key together for each shard.
  It compares log rows to history in pages of 256 and checks the final
  key. A full pass renews delivery through 90 seconds after its start.
  This is a full rescan, with work proportional to retained data.
  Slow scans or auditor loss can block delivery for the entire source.
  A storage error stops renewal. A proven mismatch writes a persistent
  halt, fencing Pull, ACK and Passed across both Gateways. Commands can
  still append. Stop writers and preserve evidence before recovery.
- The live audit trusts the writer and counter. It cannot detect every
  coordinated change to both copies and counts. The separate settled
  cart audit also compares heads, outcomes, original HTTP tokens,
  SQL receipts, totals, ACK counts and each final checkpoint position.
  Never clear a halt to bypass reconciliation. For this isolated trial
  discard the failed database and start a fresh source. A real migration
  would need to fence and drain the old source, preserve old receipts and
  waits, and rebuild affected projections. See the [trust and recovery
  design](../../docs/FDB_DELIVERY.md).

## Reproduction

Use the cached arm64 images and binding from [dense.sh](dense.sh),
PostgreSQL 19.0, the shared host load lock and a fresh database per arm.
Run in this directory. The script creates two network-isolated containers
sharing loopback. It keeps no database volumes. Keep the logs outside
the repository. To reproduce the ordering, run dense, stamped, stamped,
dense. For the original baseline use the Gateway and system test from
`cfa29b6`. The script uses the current checkout for both layouts.

```sh
../../bin/fleet-lock bash stamped.sh dense
../../bin/fleet-lock bash stamped.sh stamped
```

The native race tests use a new single SSD FDB at `/tmp/fdb.cluster`.
Run the `densesystem` test binary with `-test.run '^TestStamped'` and
`FDB_STAMPED` unset. These tests select their own layout. Ordinary
`go test ./...` excludes directories starting with an underscore.

The local [Go generator](_offer/main.go) sends the same deterministic
cart IDs over HTTP as the capacity fixture and returns receipts through
its private socket. Each run seeds 65,536 carts and allows 40 seconds to
settle. FDB 7.4.8, two Gateways, the App, subscriber, generator and any
auditor share five CPUs and 3,500 MiB. PostgreSQL has 1.5 CPUs and
900 MiB. Only the stamped arm runs the periodic audit. Both arms run
the final reconciliation. Latency includes dispatch delay. ACK/s uses
the actual elapsed time between the first and last progress samples
in the 40-second interval. Cluster counter deltas use seconds 10 and 49.

## December 16 local results

Window and audit summaries (`raw/stamped-local.jsonl`) retain both
progress endpoints as elapsed milliseconds, committed, acknowledged
and pending events. All four runs completed all 64,000 offered commands
including warmup, with zero HTTP errors or slow dispatches. Each final
audit matched 129,536 events including seed, 129,536 SQL receipts,
259,072 units and zero outstanding ACKs. Both stamped runs recorded
four successful scans over the full container lifetime.

| Arm | HTTP/s | ACK/s | p95 ms | p99 ms | Peak pending | Drain ms | FDB conflicts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dense A1 | 1279.63 | 1277.47 | 18.09 | 48.38 | 757 | 621 | 1 |
| Stamped B1 | 1279.75 | 1278.28 | 20.38 | 51.38 | 821 | 629 | 1 |
| Stamped B2 | 1279.90 | 1286.51 | 23.81 | 66.81 | 707 | 408 | 0 |
| Dense A2 | 1279.63 | 1277.99 | 21.47 | 75.41 | 796 | 436 | 0 |

Only A2 triggered the rising-backlog indicator. Its ten-second means
were 263, 294, 321 and 339 events. It drained after the load stopped.
B2 entered the measured window with a warmup backlog and caught up,
so ACK/s exceeded the offer. Neither effect establishes maximum capacity.

CPU samples (`raw/stamped-cpu.jsonl`) use the first and last five-second
samples within the measurement window, about 35 seconds apart. CPU
figures are core equivalents from process ticks and cgroup usage. Total
includes the generator and monitor and excludes PostgreSQL.

| Arm | FDB reads/s | Starts/s | Two Gateways | Auditor | FDB | Subscriber | Writer | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A1 | 27,857 | 2,904 | 0.773 | 0 | 0.519 | 0.120 | 0.276 | 1.833 |
| B1 | 26,643 | 2,929 | 0.742 | 0.033 | 0.543 | 0.120 | 0.288 | 1.876 |
| B2 | 24,821 | 2,901 | 0.781 | 0.032 | 0.563 | 0.103 | 0.301 | 1.935 |
| A2 | 27,402 | 2,893 | 0.803 | 0 | 0.545 | 0.119 | 0.290 | 1.908 |

Reads fell 4.4% and 9.4%. Gateway CPU savings were similar to the
auditor's own CPU use. Total CPU rose slightly in both pairs. The
existing shard writers already had almost no conflicts here. P95 rose
in both pairs and p99 moved in opposite directions. Keep dense as the
default. The [isolated delivery gain](../fdbpositions/TRUST.md) did not
translate to a repeatable App latency win at this offer. This result
combines a change in write concurrency, position encoding, validation
and background work. It cannot isolate the cost of any single change.
It covers fresh carts on one host, without a replicated storage tier,
hot-stream workload, crash during SQL commit or cross-cell handoff.

The race-enabled native tests also exercised an earlier-started write
committing after a different cart was acknowledged. The late event
remained visible without a retry. A 33-event decision crossed the page
boundary without losing its last ordinal. Replays, a lost commit reply,
expired grants and concurrent same-name consumers retained their original
identities. Removing event 16 of 65 let ACK and Passed reach 33 before
the audit. After the audit both Gateways refused delivery, outstanding
ACK and waits. The earlier acknowledgement was still durable.

A separate rerun with `bash stamped.sh stamped` verified the packaged
procedure after the paired comparison. It served 1,279.90 HTTP/s with
20.41 ms p95, 35.75 ms p99, zero errors, a peak of 1,270 pending events
and a 408 ms drain. All 129,536 receipts and ACKs matched again. This
unpaired check is excluded from the comparison.
