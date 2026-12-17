# Dense A profile at 1a60bc8

## Plan frozen before implementation

Keep the #31 decision and all 64 dense counters. Run one Connect App
with one generated AddItem per fresh distinct cart, one HTTP Gateway,
one local SSD FDB and one durable PostgreSQL projection database.
One or two named reactors run in that same App. Avoid repeated heads,
read-model waits and changes to the command mix. Schedule fixed arrivals
for eight seconds at 32 and 512/s (light and attempted stress, no
presumption of saturation), at most 64 in flight. Skip a full slot or
a start one period late. Compare U1, H1, H2, U2 then the reverse per
rate. U cycles all shards and H forces shard zero. Fresh namespaces,
equal-length IDs and the same binary throughout. Drain and audit each
arm before continuing. Keep errors and missed slots visible.

- Predict more FDB 1020 commits per successful Add and worse scheduled
  p95 on H at stress in both orders and name counts. Reject prioritizing
  counter coordination if either effect fails to repeat. Consider
  coalescing same-shard appends only with unchanged replay/order and
  >=15% p95 reduction without more failures or drops.
- Predict U needs more snapshot gets per delivered record at stress
  because turns cover fewer records. Two names should increase total
  probes and may raise ACK lag. Reject a lag claim unless it repeats
  in both orders. Test bounded rotating probe windows next only if
  most issued pairs go unused on busy U. Require >=50% fewer probes,
  >=15% better ACK p95 and no cold-lane starvation or command regression.
  Counts do not isolate the CPU cost of probes from SQL and ACK.
- Require exact final outcomes, counters, heads, history, log, SQL
  receipts and sums, per-name checkpoints and no grants. Reject any
  unexplained difference. No sparse comparison, HA or capacity claim.

## Reproduce offline

From experiments/foundationdbcart on macOS arm64 with Docker Desktop,
use the two cached images and binding in [DENSE](DENSE.md), Go 1.27.5,
the populated module cache and the existing shared host load lock.
Use an unused basename for each run. Keep the lock file in place.

```sh
export LOAD_LOCK=/absolute/path/to/the/existing/shared/load.lock
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash dense-profile.sh repeat
python3 -B dense_profile.py raw/profile-repeat.log
python3 -B -m unittest dense_profile_test
```

The parent holds the exclusive flock through teardown. Both containers
have networking disabled and image pulls disabled. The App, load driver,
HTTP Gateway and FDB 7.4.8 share two CPUs and 2 GiB. The App executes the
generated command directly. Its real urdr.Connect client calls the
ClusterService over loopback in the same Go process. No public ingress
RPC, proxy, synthetic storage calls or application wait on SQL. A separate
PostgreSQL 19 container (one CPU, 512 MiB, default durability) shares
a Unix socket. The script removes the disposable data and socket volumes.
The ignored build directory holds a private modfile, binding copy, Go
cache, binaries and Go overlay. The instrumented build runs go vet and
the dense suite, including process-loss tests. The stock build excludes
the profile tests. Full mise checks require unrelated services or
potential downloads and are outside this offline run.

Use the optional second argument smoke for a one-second wiring check.
The report validator expects the full campaign. The first smoke preceded
per-arm resource and within-window ACK counters. Only the eight-second
arms below enter comparisons. No warmup within arms. The databases and
process persist between arms, with fresh domains, sources and subscriber
names. Earlier rows remain, and the reverse order only partially controls
for drift. Each fresh cart receives quantity two with key once scoped to
that cart. Each reactor serially pulls, commits one SQL batch with receipts
and aggregate, then ACKs. The SQL transaction includes two statements per
new event. The 32-record page cap, random initial cursor, poll backoff,
transaction timeout, retry policy and dense sequence allocation are unchanged.

## Evidence and definitions

- Campaign log (`raw/profile-campaign.log`) contains timestamped arms,
  resource counters and full per-name metrics. The ID encodes rate, order
  index 0–7 and label. Subscriber names append a zero-based index.
  Slots skipped at dispatch were at least a period late or at the
  concurrency limit. The goroutine may start later still. StartUS covers
  scheduled to actual execution, ExecuteUS covers the AddItem call and
  ScheduledUS includes both. Arrays give nearest-rank p95 and p99 in
  microseconds. Request latencies cover successes, including completions
  after the window. InWindow counts successes before the deadline.
- A hook immediately after the binding's Commit().Get() counts actual
  CommitDecision attempts by response type. Conflicts counts FDB 1020
  and Other counts remaining commit errors. No sampled extrapolation.
  Distinct heads and outcomes leave the shard counter as the only
  overlapping ordinary command read/write key. The error alone does
  not report the conflicting key.
- Gets counts issued snapshot futures after every fan-out, including
  retries and any final canceled poll. Checked counts pairs reached by
  the selection loop. Neither measures wire reads, bytes or CPU saved.
  Pulls counts successful RPC handler returns including Empty. Acks
  counts batches and Acked counts their events. Failures excludes a
  canceled shutdown Pull. PullUS and AckUS time successful Gateway
  handlers. LagUS runs from the successful attempt's pre-commit record
  timestamp to Gateway ACK completion per event. It includes final commit,
  polling, queueing, SQL and ACK, and excludes earlier aborted attempts.
- AckInWindow counts events acknowledged by the deadline. Behind samples
  outstanding events once all commands return at or after the deadline.
  EndMS runs from start to that point. DrainMS starts at the deadline
  and includes outstanding command time plus final ACK polling at 2 ms.
  No queue-depth time series or steady-state inference.
- AUDIT gives name, receipts, units and active shard count. The audit
  consumes the complete FDB namespace, checks each scoped token, request
  fingerprint, successful outcome, head, counter, dense sequence, byte
  equality of history and log, expected event payload and all checkpoints
  with no outstanding grants. SQL uniqueness, exact cardinality and every
  receipt's cart, version, position and bytes are checked per name along
  with its total. This small in-memory audit assumes one event per cart.
- Monitor (`raw/profile-campaign.monitor`) samples roughly every three
  seconds including build. After UTC time come host free KiB and memory
  percentage, VM available KiB, full memory PSI avg10, VM free KiB,
  shared container memory bytes and, when running, SQL memory bytes
  and cumulative cpu.stat. The guard stops below 13 GiB free on either
  filesystem, 15% host memory or 1 GiB VM available, or at 5% full PSI.
  Sampling can miss short excursions. RESOURCE snapshots cover the
  shared container from just before dispatch through drain and shutdown,
  before audit. CPU seconds include FDB, driver, App and Gateway.

## Observations

Each row covers eight seconds offered plus completion and drain.
Late and busy are missed slots. Window counts on-time completions
before the end of the eight seconds. Latencies start at the scheduled
slot. CPU includes drain. The two orders are shown separately.

| Arm | OK | Window | Late | Busy | p95/p99 ms | Attempts | 1020 | CPU s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| p0320U1 | 256 | 256 | 0 | 0 | 5.97/9.83 | 256 | 0 | 1.48 |
| p0321H1 | 256 | 256 | 0 | 0 | 9.36/27.49 | 259 | 3 | 1.81 |
| p0322H2 | 256 | 256 | 0 | 0 | 7.56/11.94 | 256 | 0 | 2.31 |
| p0323U2 | 256 | 256 | 0 | 0 | 6.94/11.76 | 256 | 0 | 2.21 |
| p0324U2 | 256 | 256 | 0 | 0 | 5.81/10.99 | 256 | 0 | 2.15 |
| p0325H2 | 256 | 256 | 0 | 0 | 9.92/35.16 | 258 | 2 | 2.39 |
| p0326H1 | 256 | 256 | 0 | 0 | 8.06/12.27 | 256 | 0 | 1.70 |
| p0327U1 | 256 | 256 | 0 | 0 | 7.25/15.71 | 256 | 0 | 1.65 |
| p5120U1 | 4096 | 4095 | 0 | 0 | 6.62/11.14 | 4096 | 0 | 7.31 |
| p5121H1 | 3802 | 3743 | 14 | 280 | 636.96/2325.67 | 10711 | 6909 | 8.52 |
| p5122H2 | 3302 | 3240 | 2 | 792 | 844.21/3234.72 | 9787 | 6485 | 10.25 |
| p5123U2 | 4092 | 4090 | 4 | 0 | 9.34/18.18 | 4092 | 0 | 9.88 |
| p5124U2 | 4068 | 4066 | 28 | 0 | 11.46/22.87 | 4068 | 0 | 9.97 |
| p5125H2 | 3758 | 3715 | 3 | 335 | 621.78/2590.24 | 10893 | 7135 | 10.87 |
| p5126H1 | 4091 | 4065 | 3 | 2 | 183.66/1108.26 | 9434 | 5343 | 9.18 |
| p5127U1 | 4095 | 4094 | 1 | 0 | 4.47/8.04 | 4095 | 0 | 8.50 |

Counts below sum names. Gets/event divides by deliveries across
all names. Unused is the percentage of issued candidate pairs the
selection loop did not reach. Lag and remaining events after the
last command are per name in index order.

| Arm | Gets | Gets/event | Unused % | Empty | ACK batches | Lag p95 ms | Behind | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| p0320U1 | 59776 | 233.5 | 10.23 | 211 | 256 | 35.7 | 0 | 1 |
| p0321H1 | 57984 | 226.5 | 0.72 | 200 | 253 | 36.5 | 0 | 0 |
| p0322H2 | 115456 | 225.5 | 0.76 | 392 | 510 | 38.2/37.8 | 1/1 | 8 |
| p0323U2 | 117376 | 229.2 | 12.98 | 405 | 512 | 37.4/37.2 | 1/1 | 19 |
| p0324U2 | 117504 | 229.5 | 12.09 | 406 | 512 | 36.5/36.3 | 1/1 | 16 |
| p0325H2 | 113280 | 221.2 | 0.75 | 388 | 497 | 39.3/39.3 | 1/1 | 2 |
| p0326H1 | 58240 | 227.5 | 0.91 | 204 | 251 | 37.8 | 0 | 0 |
| p0327U1 | 59264 | 231.5 | 10.95 | 207 | 256 | 36.3 | 0 | 0 |
| p5120U1 | 237056 | 57.9 | 98.33 | 2 | 1850 | 300.3 | 85 | 200 |
| p5121H1 | 204032 | 53.7 | 0.03 | 27 | 1567 | 17.8 | 1 | 957 |
| p5122H2 | 358016 | 54.2 | 0.08 | 59 | 2738 | 23.6/23.1 | 2/2 | 1095 |
| p5123U2 | 409088 | 50.0 | 98.30 | 4 | 3192 | 387.9/391.9 | 72/73 | 265 |
| p5124U2 | 392320 | 48.2 | 98.29 | 4 | 3061 | 378.3/382.6 | 99/100 | 317 |
| p5125H2 | 390016 | 51.9 | 0.06 | 50 | 2997 | 18.0/17.7 | 3/3 | 842 |
| p5126H1 | 245632 | 60.0 | 0.04 | 28 | 1891 | 15.9 | 1 | 912 |
| p5127U1 | 285952 | 69.8 | 98.32 | 2 | 2232 | 257.7 | 68 | 327 |

## Decision

Keep dense A. Of 34,816 scheduled slots, 33,352 returned success
(33,156 within window), 55 were already late and 1,409 hit the in-flight
cap. Zero command errors and zero other commit errors. All 24 subscriber
audits passed, covering 49,596 receipts and 99,192 units. All 33,352
histories, log entries and outcomes matched. No outstanding grants,
duplicate effects, delivery failures or gaps. There were 3,220,992
candidate gets, 25,164 successful Pulls including 2,589 empty, and
22,575 ACK batches. All dense tests and both parser tests passed.

**Command contention repeated.** At 32/s all slots completed on time
with five conflicts across H. At 512/s U had zero conflicts for 16,351
successes. H had 25,872 for 14,953 successes (1.73 per success), and
all 1,409 concurrency misses. H scheduled p95 was 184–844 ms versus
4.5–11.5 ms on U in the four comparisons. Actual start p99 across
stress arms was 0.85–1.02 ms, with execution p95 of 183–844 ms on H.
Retries on the shared counter are the first target for a concentrated
write workload. Try opt-in per-shard microbatching with atomic assignment
of consecutive positions and independent outcome checks. Include added
queue time and reject on the gates above. A Gateway-local queue cannot
eliminate conflicts across Gateways. The large variation between H1
orders and missed slots preclude a stable estimate of maximum rate.
Only H hit admission pressure here.

**Delivery work changed independently.** At stress U2 had fewer gets
per delivery than H2 in both orders, contrary to the general prediction.
Batch sizes adapt to backlog. Yet U left about 98.3% of issued pairs
unchecked versus under 0.1% on H. U often found work on the first turn.
H repeatedly circled back to its only busy shard. Two names increased
total gets and per-name p95 ACK lag in both stress orders on each layout.
On U lag rose from 258–300 to 378–392 ms while command conflicts stayed
zero. H lag stayed below 24 ms at p95 despite the much slower command
tail. The lag clock excludes failed attempts and H admitted less work.
At low rate empty polls accounted for 2,413 of 5,460 Pulls. Sparse
traffic and continuous backlog merit separate tests.

Try a bounded rotating first window with full fallback for U. Compare
against the same factorial schedule and add a cold shard among hot ones.
Reject if repeated round trips hurt H, any lane stalls, or the command
and ACK gates above fail. Never drop the conflict-tracked lane recheck.
The unused fraction is a logical opportunity only. The second name also
adds SQL, grants, prefix verification and ACK work. This comparison does
not estimate the isolated wall time of a snapshot read or promise the
observed lag can be removed. No physical read count was measured.

Minimum sampled free space was 23,700,364 KiB on host and 959,014,328
KiB in the VM. Minimum host memory percentage was 46%, minimum VM
available memory 3,175,124 KiB and peak full PSI avg10 0.67%. Peak
sampled memory including build was 291,799,040 bytes in the shared group
and 141,819,904 bytes in PostgreSQL. Shared throttling deltas were below
one millisecond per arm. These short runs share one VM, Go runtime and
FDB process. They cannot establish long-term fairness, failover, host
isolation, horizontal scaling, or behavior under repeated cart updates.
