# Two independent Pull tickets

## Frozen plan at 822707b

Predict at least 10% fewer total successful Pulls and 25% fewer U
Pulls per name and block, including empty calls in total. Require
15% lower U ACK p95 and median pre-Pull wait among the slowest 1%
of U acknowledgements, per name. Reject on missing evidence, any
miss, cold starvation, lost effects, extra unsent slots, higher
scheduled write or either ACK lag p95/p99, or over 5% extra test
CPU. Also compare ACK RPC tails. Keep all WAKE clock, status, audit,
repeatability and adoption gates. Require 90% useful second entries
among issued pairs. No helper. No replacements. Diagnostic only on
early timers/sends, unstable repeats or missing steady layouts.

Use restored F and R templates, direct full scans, one App, two
names, no notifications, fixed 50 s warm start, 128/s with cap 64,
2 s warm and 8 s scored per H/U/H phase. Include a drained idle
window with subscribers running. Compare existing single vs private
pair in both orders per template for each layout (adjacent and
stride 17 with sparse cold bursts). Count every returned entry,
records, empty calls, bytes, commit conflicts, projection and ACK
costs, drops, replay and durable audits. Gate load on real isolated
race tests of the MULTI_GRANT boundary. Follow WAKE admission and
stop conditions including no retry on pressure.

## Boundary review

* Only the denseprofile test binary mounts POST /pair on its private
  listener. Names are preconfigured on that Gateway and bound to its
  sole source and cell. This is a trusted harness with a name allowlist.
  It has no authentication, registration transaction, registration
  epoch, durable pause or retry fence. The design requires all of those
  checks before serving untrusted callers. Public Pull, the normal
  Gateway, PostgreSQL, the App source and all defaults stay unchanged.
  The overlay reuses the real Reactor conversion, batch completeness
  check, handlers and individual Connect Ack. Each private response entry
  carries an eight-byte expiration in Unix ns, four-byte length (both
  big endian) and a PullResponse protobuf. The client treats its grant
  ID as opaque. An empty body means no work.
* Width one uses dense Pull. Two issues every counter/lane snapshot Get
  first, waits through primary selection, then stops at the first pending
  suffix pair in cyclic order. Errors abort. It rechecks each chosen
  lane with conflicts, including generation overflow, checkpoint, active
  range, source, name, shard and takeover time. Monotone counters bound
  exact ordinary log and history reads in that transaction. Both copies
  must agree at consecutive expected positions. No cross-lane order.
* Keep whole ranges, at most 32 records total and one extra lane.
  Charge actual log values once against 1 MiB and separately bound
  encoded messages plus framing at 1 MiB + 32 KiB. A large primary
  still fits 32 × 64 KiB + 32 KiB alone. History verification reads
  another copy, and a rejected spare can cost a full prefix read.
  Limit FDB transaction size to 256 KiB with both the approximate
  size check and native limit. This measures mutations and conflicts,
  not read payloads. Stop bundling at 100 ms before commit, with a
  500 ms FDB timeout. No retry of the wide attempt. On 1020 conflict
  or local budget abort start a fresh ordinary Pull (dense defaults
  5 s and 20 retries). Never assume a timeout means rollback.
* Stage separate incremented generations, nonces, exact ranges and
  10 s leases. Commit both or neither. Return only after commit and
  CAS through the last chosen lane on success. Single fallback keeps
  the original cursor reservation. A rival can invalidate both, and
  a slow read or lost response can delay both. No reset to the first
  hot lane to fill width. Full scans, a rotating cursor and bounded
  turns preserve opportunities for cold work, without a latency bound.
* One synchronous poll per name and App, at most two entries in hand,
  one handler at a time. Failed or stranded leases can remain on other
  lanes. Restrict the next poll to one after an error or over 100 ms
  in application work including ACK, a proxy for SQL pressure. Retain
  the 30 ms empty wait. Give each handler the remaining lease less
  250 ms and skip expired work. The existing ACK checks exact ticket,
  checkpoint, source, generation, name and prefix strictly before that
  cutoff. Takeover begins at expiry plus 250 ms. Neither check fences
  commit time or proves bounded clock skew. A first error does not
  cancel its sibling. On an uncertain return with time left, check
  Passed at the last position. Only durable progress resolves it.
* SQL receipts keyed by projection and original position accompany
  the effects. A crash after SQL can repeat work before an independent
  ACK. Verify identity and deduplicate. No atomicity across systems.
  More consumers may increase conflicts. They cannot split a hot lane,
  remove shared FDB and SQL contention or migrate data. Failure stalls
  this cell. No other cell, migration or physical HA is exercised.
  Changing routing requires separate fencing and safe movement as in
  [FDB_DESIGN](../../docs/FDB_DESIGN.md).

## Offline procedure

From this directory with the verified existing shared host LOAD_LOCK
and local Docker socket, cached Go modules, urdr-fdb748 and postgres:19.0.
Use new suffixes. The lock spans admission through cleanup. Preserve
WAKE's 60 consecutive seconds below 1% VM full memory PSI avg10 within
600 s, restarting the interval on gaps over four seconds. Stop without
retry at 5%, under 13 GiB free on either disk, under 15% host memory
free or under 1 GiB VM available. Three-second samples can miss spikes.
Only network none, pull never, private socket volume and loopback.
Test and FDB share 2 CPUs and 2 GiB, SQL gets 1 CPU and 512 MiB.

```bash
set -eo pipefail
test -f "$LOAD_LOCK"
python3 -B -m unittest pull_pair_test wake_test lane_cutoff_test lane_probe_test demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B lock.py bash subscriber.sh freshgreen race >raw/freshgreen-wrapper.log 2>&1
python3 -B lock.py bash subscriber.sh freshpair pair >raw/freshpair-wrapper.log 2>&1
python3 -B pull_pair.py raw/profile-freshpair.log >raw/freshpair-report.log
```

Use F0 F1 R3 R2 R0 R1 F3 F2 F2 F3 R1 R0 R2 R3 F1 F0. Even is
single, odd pair. 0/1 use adjacent U and hot zero, 2/3 use WAKE's
stride 17, hot 47 and four sparse cold slots per H2 second. Include
two seconds of drained polling after score in cost and total calls.
Use the same binary and framing in both arms. This controls transport
within the experiment but does not compare against public Connect
Pull latency. Only two observations per template, mode and layout
and no separate steady suite, so the adoption gate cannot pass.

## Decision

**Reject adoption. Keep single Pull.** In this local run pairing cut
successful Pulls by 15.99% overall and U-anchored calls by 40.70%.
It saved only 0.37% of response body bytes. Each lane still needs
projection and ACK. All eight comparisons cleared the call reduction
and CPU screens. Only the first cleared every paired screen. Six of
eight template/mode cells already exceeded 1.2 max/min on at least
one write or lag tail in just two repeats. Diagnostic only.

[Plan](PULL_PAIR.md) c6444fc, implementation b4a3834.
Client red (`raw/pair-red.log`) and a missing report grouping function
preceded green. The initial race (`raw/profile-pairrace.log`) passed,
then the expanded race (`raw/profile-pairgreen.log`) passed 25 tests
before load. Both used real FDB and PostgreSQL, offline build and vet.
The comparison report and client tests passed with the earlier suites
(53 Python tests). Full mise check needs dependencies and services
outside the offline constraints and was omitted.

The race suite interleaved a rival second-lane grant before commit,
required two transaction callbacks and only the uncontested lane in
the response. It rejected altered ranges, expired, stale and duplicate
tickets. It discarded committed results, checked no reacquisition
until the inclusive takeover edge, then generation two on both.
It rejected damaged history, log and generation overflow without
committing the first lane. Other cases covered pending hints, cold
progress, cancellation, count and value limits including large
singletons, independent sibling handling and a simulated slow first
handler using a clock jump. Discarded successful ACK replies resolved
through Passed. The pair App stopped by cancellation immediately after
SQL and before either ACK. A distinct App and Gateway after simulated
expiry saw one duplicate, two receipts and four units. TestApp
separately exercised process exit. These are injected boundaries, not
a test of clock synchronization, partitions or arbitrary side effects.

Run (`raw/profile-pullpair.log`) · analysis (`raw/pullpair-report.log`) ·
monitor (`raw/profile-pullpair.monitor`) · wrapper (`raw/pullpair-wrapper.log`).
Admission after 60.483 quiet seconds. Across 511 samples minima were
23,573,080 and 958,444,688 KiB free, 48% host memory free and
2,995,412 KiB VM available. Peak full memory PSI avg10 was 0.59%.
Largest paired monitor gap 4 s. Cleanup removed both containers and
the socket volume. All 64 status checks passed. Warm and score starts
were 50.02–50.06 and 63.17–63.24 s, gap 7.036–7.080 s. No early
wall sends or early fired timers detected. Maximum absolute scheduled
wall versus monotonic write discrepancy 3,518,945 ns.

| Stage | Offered | OK | Late unsent | Busy unsent | Command conflicts |
|---|---:|---:|---:|---:|---:|
| Seed |40000|39915|67|18|0|
| Warm |12288|12284|4|0|170|
| Single |24576|24559|17|0|176|
| Pair |24576|24566|10|0|223|

All 101,324 successful commands replayed with original version, state
and token without another commit attempt. Dense log, counters, both
copies, outcomes, heads and checkpoints reconciled with no active
grant. SQL matched 202,648 receipts and 405,296 units. No command or
delivery failures. No scored Pull commit conflicts (FDB 1020). This
does not establish scaling under contention.

| Layout | Width | Calls / successful | Empty | Paired | Grants | Records | U calls | Body bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Adjacent |1|20083 / 20083|3984|0|16099|24546|8177|5716699|
| Adjacent |2|16927 / 16925|4289|3356|15992|24564|4837|5697589|
| Stride |1|20217 / 20217|4027|0|16190|24572|8192|5767408|
| Stride |2|16936 / 16931|4297|3440|16074|24568|4870|5744385|

Calls count Gateway entries, including seven canceled calls without
a successful result. Empty, paired and U count successful calls.
U uses the first record's scheduled slot. Both names combined.
Successful grants per Pull rose from 0.801 to 0.947, or 1 to 1.269
on hits alone. All 6,796 second entries reached ACK. Idle client
returns by issue time were 945 and 947, all empty. Both widths
delivered all 256 cold positions across names, maximum lag 53.824 ms.
Bytes are framed response bodies before network overhead.

| Median trial statistic (ms except CPU seconds) | Single | Pair |
|---|---:|---:|
| Test cgroup CPU |12.797|12.160|
| SQL cgroup CPU |0.808|0.801|
| Scheduled writes p95 / p99 |5.898 / 12.068|5.658 / 11.419|
| Pull p95 / p99 |4.610 / 7.614|4.864 / 7.801|
| SQL p95 / p99 |1.004 / 2.110|1.037 / 2.171|
| ACK RPC p95 / p99 |2.892 / 5.395|2.837 / 5.062|
| ACK lag p95 / p99 |39.128 / 53.734|35.979 / 44.121|
| Adjacent U lag p95 |57.630|35.386|
| Stride U lag p95 |43.193|39.192|

CPU and writes use eight trials per arm. Delivery uses 16 trial/name
statistics per arm, eight for layout-specific rows. U lag and slowest
1% median positive pre-Pull both improved by at least 15% for both
names in every adjacent block and in no stride block. Pair added
unsent slots in blocks 3 and 4. Write p99 increased in blocks 2, 3,
5, 6 and 8, up to 1.561 times single. The comparison cannot isolate
a cause or guarantee a throughput gain.

Report key. COST lists test CPU µs, misses, scheduled write and both
lag p95/p99 µs, command and Pull conflicts and early sends. DELIVERY
lists name, calls, successes, empty, pairs, ACKs, records, body bytes,
snapshot Gets, grants per success and per hit, Gateway Pull, SQL per
grant, Gateway ACK and lag p95/p99 µs, idle returns, cold count and
max lag µs and early fired timers. BENEFIT lists name, successful
Pulls, U anchors, U lag p95 µs, slowest 1% U median pre-Pull ns
(clipped at zero) and ACK RPC p95/p99 µs. COMPARE lists block,
clock/cold check, paired limits check, then pair/single ratios for
the first eight COST values and both BENEFIT rows without names.
A positive count over zero is infinite. STABLE retains the four-run
requirement. WORK follows [history](HISTORY_CONTROL.md).
