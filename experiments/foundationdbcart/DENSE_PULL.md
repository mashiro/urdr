# Dense Pull window at dc740e9

## Design and rejection criteria recorded before implementation

Keep #32's direct commands, real Connect App, loopback HTTP Gateway,
64 shards, SSD FDB, durable SQL and eight-second schedule with 64 slots
in flight. Compare F (original full snapshot) with W (eight adjacent
shards starting at the existing cursor, then all remaining shards in
parallel on a miss). Eight limits the first wave to one eighth of the
original while allowing some skips. Never issue more than 64 pairs per
attempt. Keep the original cyclic selection order, tracked lane and
prefix reads, grant generation, clock rules, ACK and Passed. Test real
FDB races across Gateways, unrelated ACK, expiry, redelivery, prefix
conflicts and rotation past a still busy lane.

At 32 and 512/s run U1 H1 H2 U2 with F then W within each and
reverse the entire sequence per rate. U cycles shards, H uses zero.
The digit counts names. Add M2 at 512/s (F W W F), one slot per
64 on shard 63 and the rest on zero. Require cold acknowledgements in
both halves of the load window per name and exact final delivery.
Record cold counts and maximum lag. Reject any audit, replay, delivery
or fairness failure. Replay all successes after drain before checking
FDB and SQL as in #33.

Expect fewer candidate Gets per delivered event and lower ACK lag on
busy U, but an extra round trip on H and empty polls. Require at least
50% fewer Gets/event and 15% lower event ACK lag p95 for every name
in both orders on busy U. Reject adoption on any increase in missed
slots, errors, scheduled write p95/p99 or H ACK lag p95 per pair.
No tuning after seeing results. Treat short noisy differences as
insufficient evidence for adoption, not proof of causality.

## Reproduction

The plan is commit 71e7015. From experiments/foundationdbcart use the
cached arm64 images, FDB 7.4.8 binding and Go 1.27.5 setup described in
[DENSE_PROFILE](DENSE_PROFILE.md). Choose an unused basename for repeat.

```sh
export LOAD_LOCK=/absolute/path/to/the/existing/shared/load.lock
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash dense-profile.sh repeat pull || exit 1
python3 -B dense_pull.py raw/profile-repeat.log
python3 -B -m unittest dense_pull_test dense_profile_test dense_batch_test
```

The Python parent holds the host flock until cleanup. Leave the file
in place. Both containers use network none and pull never. Module
fetching is disabled. The wrapper guards host and VM free space at
13 GiB, host free memory at 15%, VM available memory at 1 GiB and
full memory PSI avg10 below 5%. It samples approximately every three
seconds and removes its containers and volumes. Short spikes may escape
sampling. The offline scope excludes the repository-wide mise checks
that can fetch dependencies or bring up unrelated services.

Use `-pull-window` on the experimental Gateway to opt in. The default
issues all futures in physical shard order. W issues in cursor order
and wraps at the end. With eight or fewer shards W needs one wave.
Both consume hints in identical cyclic order and keep the random
initial cursor and compare-and-swap after selection. No durable cursor,
new coordination key or change to public protocols. Restart can change
the next starting shard. A constantly busy shard still yields after
one page of up to 32 records. A full miss costs a second dependent
wave on W. A hot command counter remains shared across writers.

## Verification and measurement

The first test build failed on the missing window switch. After adding
mixed IDs a stale boolean argument also failed compilation and was
corrected. A one-second-per-arm wiring check preceded the scored run.
The latter also enables W on both TestApp Gateway processes. That test
exits a consumer immediately after durable SQL commit and before ACK,
then verifies redelivery to a replacement through the other Gateway,
one duplicate receipt suppressed, exact totals and Passed. Separate
real FDB tests cover simultaneous Pulls, generation fencing after
expiry, a competing grant forcing a retry, and an ACK on an unselected
lane without retry. Clearing a log or history key after fallback
selection forces a retry and data loss error. A two-page backlog yields
to another shard on the next turn. TestProbeWaves checks a wrapped hit
and an empty scan with a live grant.

The scored arms share one process for the driver, generated AddItem,
urdr.Connect client and HTTP test server. These and FDB share two CPUs
and 2 GiB. PostgreSQL 19 has one CPU and 512 MiB in the same VM and
connects by Unix socket. Each name commits receipts and totals before
ACK. Each arm has a new namespace. Earlier data remains. No warmup.
Each fresh cart receives quantity two. The driver skips arrivals at
least a period late or over the concurrency cap. Replays use the same
command identity after stopping reactors. Require the original token,
version and state with no new commit attempt. The complete namespace
and SQL audit follows [DENSE_WIDTH](DENSE_WIDTH.md).

Log (`raw/profile-pull.log`) IDs encode rate, index, layout, mode and
name count. A final digit on a subscriber identifies the name.
The report prints scheduled write, Pull handler, ACK handler and
event ACK lag p95/p99 in ms (nearest rank). Scheduled time includes
start delay and retries. Lag runs from final attempt record time
through commit, delivery, SQL and Gateway ACK. Behind counts events
pending after all commands return at or after the deadline. Drain
starts at the deadline. InWindow and AckInWindow use the deadline
itself. Scans count initial fan-outs including retries and canceled
shutdown work. Fallback rate divides second waves by Scans.
Empty counts successful empty Pulls. Gets counts issued candidate
futures only, two per shard. These counts do not measure physical
reads, bytes, or CPU saved. Raw latency arrays use microseconds.

## Matched arms

Values always read F → W. FW and WF give chronological order within
a pair. OK counts successes, including late completions. Write shows
scheduled p95/p99. Gets/event and W fallback percent pool all names.
Lag shows per-name p95 in index order. Admission means more slots
missed. Write and lag flags identify failed percentiles and name
indices. A pass applies only to the gates defined for that pair.
The per-arm report (`raw/pull-report.log`) includes both RPC tails,
event tails, late and busy misses, empty polls, counts and backlog.

| Layout, names, order | Offered/s | OK | Write ms | Gets/event | W fallback % | Lag ms | Gates |
|---|---:|---:|---:|---:|---:|---:|---|
| U1 FW | 32 | 256 → 256 | 6.65/17.92 → 6.28/13.08 | 232.00 → 206.00 | 87.85 | 37.48 → 36.66 | pass |
| H1 FW | 32 | 256 → 256 | 8.05/17.36 → 5.97/13.15 | 228.50 → 228.00 | 100.00 | 36.67 → 37.30 | lag0 |
| H2 FW | 32 | 256 → 256 | 6.17/18.72 → 6.33/9.15 | 225.25 → 224.25 | 100.00 | 37.60/37.59 → 37.38/37.27 | write95 |
| U2 FW | 32 | 256 → 256 | 5.62/8.08 → 5.91/8.73 | 230.00 → 204.72 | 87.88 | 35.72/36.06 → 36.94/37.23 | write95, write99 |
| U2 WF | 32 | 256 → 256 | 7.45/11.53 → 6.44/12.83 | 228.50 → 200.88 | 86.40 | 37.38/36.98 → 37.23/37.08 | write99 |
| H2 WF | 32 | 256 → 256 | 5.57/8.64 → 6.40/10.70 | 226.75 → 224.00 | 100.00 | 37.21/36.97 → 37.45/37.49 | write95, write99, lag0, lag1 |
| H1 WF | 32 | 256 → 256 | 6.64/10.79 → 7.00/9.82 | 231.00 → 228.00 | 100.00 | 36.65 → 37.87 | write95, lag0 |
| U1 WF | 32 | 256 → 256 | 5.93/8.66 → 5.89/17.27 | 233.00 → 208.75 | 88.77 | 36.02 → 37.14 | write99 |
| U1 FW | 512 | 4092 → 4093 | 4.21/6.79 → 4.00/6.64 | 70.94 → 12.59 | 0.09 | 244.12 → 177.83 | pass |
| H1 FW | 512 | 4095 → 4088 | 123.42/888.37 → 162.15/1035.44 | 63.33 → 57.27 | 100.00 | 12.77 → 12.66 | admission, write95, write99 |
| H2 FW | 512 | 4053 → 3978 | 457.70/1884.06 → 460.47/2275.53 | 51.65 → 46.79 | 100.00 | 15.68/15.34 → 17.07/17.33 | admission, write95, write99, lag0, lag1 |
| U2 FW | 512 | 4096 → 4077 | 4.67/7.14 → 3.89/7.35 | 61.89 → 11.66 | 0.12 | 263.59/262.79 → 183.45/182.12 | admission, write99 |
| U2 WF | 512 | 4096 → 4094 | 5.44/10.06 → 4.53/8.61 | 58.53 → 11.59 | 0.10 | 276.92/274.44 → 199.00/203.52 | admission |
| H2 WF | 512 | 3404 → 3534 | 734.21/2806.91 → 764.70/2529.66 | 48.04 → 44.80 | 100.00 | 21.74/21.85 → 22.18/22.74 | write95, lag0, lag1 |
| H1 WF | 512 | 3768 → 3901 | 418.39/2076.94 → 426.83/2096.56 | 49.60 → 48.40 | 99.93 | 19.32 → 20.53 | write95, write99, lag0 |
| U1 WF | 512 | 4065 → 4059 | 8.08/14.15 → 6.50/11.20 | 50.26 → 8.67 | 0.14 | 370.93 → 255.62 | admission |
| M2 FW | 512 | 3198 → 3133 | 912.24/3145.14 → 843.18/3175.50 | 44.49 → 40.56 | 95.45 | 27.17/26.50 → 26.40/25.23 | admission, write99 |
| M2 WF | 512 | 3405 → 3343 | 839.79/2669.98 → 791.89/2611.43 | 45.73 → 39.30 | 95.19 | 22.38/22.24 → 26.85/26.20 | admission |

## Decision

Keep full prefetch by default. W met both busy U delivery targets in
all six per-name comparisons. Gets/event fell 80.1–82.8% and ACK lag
p95 fell 25.8–31.1%. Pull p95 moved from 3.00–4.62 to 1.96–2.84 ms.
The number still behind after the last command dropped from 64–81
to 12–51 per name. W served more batches while issuing fewer Gets.
However, three of four busy U pairs had more late skips and one
had higher write p99. Light U still fell back on 86–89% of attempts.

H issued almost every candidate in two waves. Both orders at 512/s
showed higher write p95 for both name counts. H2 also had higher ACK
lag p95 for each name in both orders. Hot counter retries and differing
admission make the size and cause of these differences uncertain.
There is no general win. One possible follow-up is to switch back to
full prefetch after repeated misses, retaining the cursor and testing
transitions between layouts under the same gates.

Each M arm offered 64 cold slots. In forward F and W each admitted
47. Both names acknowledged 21 and 25 in the two halves on F, 28
and 18 on W. In reverse W admitted 51 and F admitted 48. Both names
acknowledged 24 and 26 on W, 24 and 23 on F. Each name acknowledged
one more after each window. Maximum cold lag was 55.729 ms on F and
28.399 ms on W. All admitted cold records reached both projections.
This shows progress during this run. It cannot guarantee bounded
waiting under arbitrary contention, restarts or clock skew.

Across 36 arms, 86,016 slots produced 80,668 successes (80,003 within
window), 176 late skips and 5,172 busy skips. The 156,279 decision
attempts included 75,611 conflicts. No command, other commit or
delivery errors. All 80,668 replays matched without additional commits.
All 56 subscriber audits matched 127,127 receipts and 254,254 units
with exact checkpoints, no outstanding grants and no unexplained
keys. There were 6,537,392 candidate Gets, 66,546 Pulls, 5,437 empty
responses and 61,109 ACK batches.

The monitor (`raw/profile-pull.monitor`) recorded minima of 25,285,192
and 959,029,424 KiB free on host and VM, 48% host free memory and
3,064,684 KiB VM available. Peak full memory PSI avg10 was 0.18%.
The shared VM, short repetitions and drift limit inference. No
capacity, scaling or failure isolation claim. Adding Gateways does
not partition a hot counter or change ownership. Cell unavailability
still prevents durable progress. The experiment changes no persisted
layout and requires no data migration.

The scored Go suite ended in PASS. The outer logging command (`raw/pull-wrapper.log`)
then assigned to the read-only zsh variable status, losing the wrapper
exit code. The final monitor sample, test output and independent Docker
inventory check confirmed completion and removal of the run's containers
and volumes. A separate one-second-per-arm pull-smoke rerun checks the
wrapper exit (`raw/pull-verify-wrapper.log`) with corrected shell logging.
Only the eight-second arms enter the table. Eight Python tests cover
the gate thresholds and saved campaigns.
