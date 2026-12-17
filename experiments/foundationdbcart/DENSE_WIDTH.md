# Dense queue width control at 185beab

## Prespecified hypothesis and decision

Local per-shard serialization alone may suffice on concentrated writes
with one Gateway. Two independent queues can still contend in FDB, so
groups of up to eight may help there. Test D (unchanged direct), S (same
queue and transaction code capped at one), B (cap eight). Hold everything
else in [DENSE_BATCH](DENSE_BATCH.md) fixed. One generated AddItem per
distinct fresh cart, real HTTP, one subscriber, FDB and durable SQL.
Offer 512/s for eight seconds per arm with the original 64 in-flight
limit. For one Gateway then two run UD US UB HD HS HB and the reverse.
U cycles all 64 shards. H uses only shard zero. No warmup or reranking.
Report both orders, p95/p99 from scheduled arrival, actual widths, wait,
1020s, ACK lag, successes and missed slots. Audit and replay every arm.

Apply the original gate to H for each Gateway count independently.
Each candidate against D needs at least 15% lower scheduled p95 in
both orders with no increase in errors or missed slots per pair.
Apply the same rule to B against S for incremental value. Reject
sufficiency if S fails against D or B passes against S. Failure of both
candidates does not establish a winner. Flag uniform regressions and
avoid general adoption on any regression. Reject on any unexplained
replay, history, log, outcome, sequence, checkpoint or SQL difference,
or incomplete wrapper execution. No shared-VM capacity claim.

## Offline reproduction

From experiments/foundationdbcart use the populated Go cache, Go
1.27.5 and local arm64 Docker images in [DENSE](DENSE.md). Reserve the
same shared host lock. Choose a fresh basename instead of repeat.

```sh
export LOAD_LOCK=/absolute/path/to/the/existing/shared/load.lock
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash dense-profile.sh repeat width || exit 1
python3 -B dense_batch.py raw/profile-repeat.log --width
python3 -B -m unittest dense_batch_test dense_profile_test
```

The unit tests validate the saved logs and reject missing evidence
and a merged pair in a width-one histogram. The shell wrapper and
lock parent are unchanged from 185beab. Hold the exclusive flock
through teardown and leave the lock file in place. Both containers
use network none and pulls disabled. Module fetching is disabled.
The existing guard samples host and VM space, memory and full PSI
every few seconds. The repository-wide mise check can fetch dependencies
and start unrelated services and was excluded from this offline run.

The experimental server remains direct by default. Use `-batch` for
the original cap of eight, or `-batch -batch-width=1` for S. Both
use the same queue, one drainer per active local shard, no fill timer,
the same validation, tracked reads, outcome checks, retry budget and
group transaction. S admits only the first waiting member per turn.
Two Gateways have independent queues and rely on FDB for exclusion.
The default command path and Pull are unchanged. A blocked transaction
delays later members of that local queue. The queue remains volatile.
Resubmit under the same identity after an uncertain result.

TestBatchSerial and TestBatchBurst hold one commit open, enqueue
nine more requests, then verify ten singleton transactions versus
groups of 1, 8 and 1. Both check that stale empty and rejected decisions
leave no outcomes, and that subsequent two-event appends get consecutive
positions. The initial test build failed on the missing width argument.

## Measurement

The same binary executes each generated AddItem with quantity two
through urdr.Connect and loopback HTTP. Each arm has a fresh domain,
source and subscriber. In the two-Gateway case slot i uses client
(i + floor(i/64)) mod 2. One reactor on the first endpoint commits
receipts and units to PostgreSQL before ACK. The driver, App, HTTP
servers and single SSD FDB share two CPUs and 2 GiB. PostgreSQL uses
one CPU and 512 MiB on the same Docker VM with a shared Unix socket.
Earlier arms remain in the databases. Order reversal only partly
controls for drift. This experiment cannot measure sustained capacity,
host isolation, failover or horizontal scaling.

Scheduled and queue times and ACK lag are nearest-rank p95/p99 in ms.
Scheduled covers the intended slot through successful response with
retries. Queue runs from admission after cloning to group dispatch.
Width averages commands per dispatched group, excluding retries.
Attempts and 1020 count decision commit attempts and FDB conflicts.
Late skips are at least one period behind at dispatch. Busy skips hit
64 in flight. ACK lag runs from the final attempt's event timestamp
through SQL and ACK, excluding queue time and earlier retries.
The raw log (`raw/profile-width.log`) includes microseconds, histograms,
RPC times, in-window completions, drain and audit counts.

Every successful command is replayed outside the window, via the
opposite endpoint when available. Require identical token, state and
version without another commit. Then consume all FDB namespace rows
and verify request fingerprints, saved outcomes, heads, counters,
dense positions, log and history bytes, payloads and exact checkpoints
without active grants. Check each SQL receipt and the aggregate.

## Results

Each ID encodes the rate, order index, layout, mode and Gateway count.
Direct has no queue. Rounded queue values of 0.00 ms on U include
1–2 µs waits at p95. Each arm offered 4,096 slots.

| Arm | OK | Late/busy | Scheduled ms | Queue ms | Width | Attempts | 1020 | ACK lag ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| b51200UD1 | 4093 | 3/0 | 4.81/8.89 | – | 1.00 | 4093 | 0 | 272.01/319.60 |
| b51201US1 | 4076 | 20/0 | 4.76/11.34 | 0.00/0.01 | 1.00 | 4076 | 0 | 275.55/332.21 |
| b51202UB1 | 4095 | 1/0 | 4.70/8.05 | 0.00/0.01 | 1.00 | 4095 | 0 | 272.27/304.18 |
| b51203HD1 | 3841 | 2/253 | 555.85/2307.64 | – | 1.00 | 10945 | 7104 | 15.32/26.44 |
| b51204HS1 | 4093 | 3/0 | 14.03/34.31 | 10.30/27.69 | 1.00 | 4093 | 0 | 11.99/19.96 |
| b51205HB1 | 4091 | 5/0 | 7.21/15.61 | 1.66/5.20 | 1.05 | 3883 | 0 | 16.66/35.15 |
| b51206HB1 | 4092 | 4/0 | 6.08/14.25 | 1.36/3.99 | 1.04 | 3929 | 0 | 14.02/25.75 |
| b51207HS1 | 4037 | 6/53 | 83.23/179.12 | 79.38/174.16 | 1.00 | 4037 | 0 | 13.86/27.72 |
| b51208HD1 | 4011 | 0/85 | 416.44/2053.79 | – | 1.00 | 10661 | 6650 | 13.74/24.29 |
| b51209UB1 | 4096 | 0/0 | 4.46/8.62 | 0.00/0.01 | 1.00 | 4096 | 0 | 254.26/299.32 |
| b51210US1 | 4094 | 2/0 | 5.21/11.37 | 0.00/0.01 | 1.00 | 4094 | 0 | 259.99/295.65 |
| b51211UD1 | 4096 | 0/0 | 5.02/8.57 | – | 1.00 | 4096 | 0 | 268.49/332.28 |
| b51212UD2 | 4094 | 2/0 | 4.76/7.60 | – | 1.00 | 4094 | 0 | 255.75/290.41 |
| b51213US2 | 4090 | 6/0 | 4.08/9.10 | 0.00/0.01 | 1.00 | 4090 | 0 | 218.28/263.05 |
| b51214UB2 | 4094 | 2/0 | 3.87/6.54 | 0.00/0.01 | 1.00 | 4094 | 0 | 222.57/261.34 |
| b51215HD2 | 4045 | 51/0 | 94.01/706.13 | – | 1.00 | 8143 | 4098 | 12.23/20.23 |
| b51216HS2 | 4094 | 2/0 | 120.16/167.54 | 115.22/162.94 | 1.00 | 4683 | 589 | 30.88/36.70 |
| b51217HB2 | 4095 | 1/0 | 26.15/52.43 | 18.87/43.37 | 1.23 | 3865 | 534 | 30.75/37.27 |
| b51218HB2 | 4015 | 1/80 | 42.27/263.46 | 33.70/258.37 | 1.25 | 3714 | 512 | 30.61/37.41 |
| b51219HS2 | 3810 | 2/284 | 215.41/412.73 | 208.47/406.99 | 1.00 | 4206 | 396 | 29.69/36.72 |
| b51220HD2 | 4095 | 1/0 | 68.50/426.31 | – | 1.00 | 7653 | 3558 | 11.63/17.77 |
| b51221UB2 | 4091 | 5/0 | 4.10/6.73 | 0.00/0.01 | 1.00 | 4091 | 0 | 222.91/272.29 |
| b51222US2 | 4075 | 21/0 | 4.76/8.85 | 0.00/0.01 | 1.00 | 4075 | 0 | 243.15/294.75 |
| b51223UD2 | 4077 | 19/0 | 5.67/10.21 | – | 1.00 | 4077 | 0 | 253.80/306.54 |

## Decision

Keep the default direct. Serialization alone met the hot-shard gate
with one Gateway. With two, width eight had measurable additional
value over serialization, yet neither queued mode passed against direct.

| H comparison | Forward p95 reduction | Reverse p95 reduction | Misses forward | Misses reverse | Gate |
|---|---:|---:|---:|---:|---|
| 1 Gateway D → S | 97.48% | 80.01% | 255 → 3 | 85 → 59 | Pass |
| 1 Gateway D → B | 98.70% | 98.54% | 255 → 5 | 85 → 4 | Pass |
| 1 Gateway S → B | 48.58% | 92.69% | 3 → 5 | 59 → 4 | Fail |
| 2 Gateways D → S | −27.81% | −214.48% | 51 → 2 | 1 → 286 | Fail |
| 2 Gateways D → B | 72.18% | 38.30% | 51 → 1 | 1 → 81 | Fail |
| 2 Gateways S → B | 78.24% | 80.38% | 2 → 1 | 286 → 81 | Pass |

**One Gateway.** Both queues eliminated all observed H conflicts
(13,754 for 7,852 direct successes). This supports a substantial
serialization effect. S still spent 10.30 and 79.38 ms at queue p95.
With B only 234 of 7,812 groups combined commands, yet queue p95 fell
to 1.66 and 1.36 ms and scheduled p99 fell in both orders. Across the
two windows D, S and B completed 7,760, 8,124 and 8,181 on time.
B increased ACK lag p95 versus S both times. Two extra late skips in
the first S → B comparison prevent declaring an incremental win under
the frozen rule. This does not establish equivalence.

**Two Gateways.** H conflicts per success fell from 7,656/8,140 (0.94)
with D to 985/7,904 (0.125) with S and 1,046/8,110 (0.129) with B.
Fewer conflicts alone did not predict response time. S queue p95
reached 115 and 208 ms. B averaged 1.23 and 1.25 commands per group,
including 71 full groups, and cut queue p95 to 19 and 34 ms. B still
hit 80 busy skips and 258 ms queue p99 in reverse. On-time completions
were 8,106, 7,857 and 8,101 respectively. ACK lag p95 increased from
12 ms to about 30–31 ms for both queues. ACK RPC p95 stayed between
2.19 and 2.56 ms. A slow retry can delay subsequent requests on that
Gateway even while the other makes progress.

**Uniform control.** All groups were singletons and conflicts were
zero. S had more missed slots than D in all four comparisons and
one-Gateway reverse p95 grew by 3.84%. B beat D on two-Gateway p95
in both orders, but no commands were combined. Do not attribute this
to width. The one-Gateway B versus S reduction was 1.30% and 14.38%,
and with two Gateways 5.15% and 13.89%. None reached 15%. Uniform ACK
lag p95 ranged from 218 to 276 ms. Two short repetitions, drift, timing
jitter and different admissions limit causal conclusions.

## Verification

The wrapper (`raw/width-wrapper.log`) exited zero after the full campaign
and cleanup. SHA-256 before and after matched for dense-profile.sh
(`3680454a609c11860be82f7932b7faa1e0bf43bac8fbe8eb334075ec96d7d170`)
and lock.py
(`3825c75a783a8502d65c0dd050437b748612074107512a919b4a76e985e0ffc3`).
Go vet, the dense test suite, 24 scored arms and six Python tests passed.
Of 98,304 scheduled slots, 97,390 succeeded, 97,192 within their windows,
159 were late and 755 hit the concurrency cap. Zero command or delivery
errors. The 118,883 decision attempts included 23,441 conflicts and no
other commit errors. All 97,390 replays matched without extra commits.
All 24 audits passed with 97,390 receipts and 194,780 units, no gaps,
unexpected keys, outstanding grants or checkpoint differences.

The monitor (`raw/profile-width.monitor`) recorded minimum host and VM
free space of 24,118,280 and 958,872,040 KiB, minimum host memory
percentage 46%, minimum VM available 3,011,516 KiB and peak full memory
PSI avg10 of 0.02%. Sampling can miss brief excursions.
