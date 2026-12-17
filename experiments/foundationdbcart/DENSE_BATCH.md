# Local dense write batching at d26e4bd

See [the width-one control](DENSE_WIDTH.md) for the follow-up separating
local serialization from combining queued commands.

## Frozen design and rejection rules

Keep the #32 App, 64 counters, generated command, real HTTP, FDB,
durable SQL and one subscriber. Compare direct D and opt-in B on
uniform U and shard-zero H distinct carts. Per rate (32 then 512/s)
run UD, UB, HD, HB and reverse for one then two Gateway instances.
Eight seconds per arm, 64 in flight and the original missed-slot rule.
Alternate command clients by slot on two endpoints with independent
queues sharing FDB. Keep delivery on the first. No leader or Pull change.

One transient drainer per busy local shard. Immediately take a FIFO
prefix of at most eight distinct streams, 256 events and 1 MiB of
requests. Stop at a repeated stream or size boundary. Bound waiting
to 64 per shard and reject overflow. Stop admission and finish accepted
work on close. Skip canceled work before dispatch. In flight the caller
can leave with an uncertain result. Retry the transaction with fresh
heads, outcomes and one tracked counter read. Stage each command before
writing either copy. Allocate only for valid new appends. A storage
failure can still affect every participant. No persistent queue.

Predict less contention and lower scheduled p95 on H at 512/s, with
residual conflicts at two Gateways and little batching on U or at 32/s.
Require >=15% scheduled p95 reduction in both orders at stress on H,
no increase in errors or missed slots per pair, and exact reconciliation
including replay. Score each Gateway count separately. Report light
load, uniform regressions, queue time, actual widths, attempts, 1020s,
p99 and ACK lag. Reject general adoption on regressions or any
integrity discrepancy. No capacity or isolation inference.

## Reproduction and interpretation

Use the cached images, module cache, Go version and machine controls
in [DENSE_PROFILE](DENSE_PROFILE.md). From experiments/foundationdbcart
choose unused log basenames and the existing shared host lock.

```sh
export LOAD_LOCK=/absolute/path/to/the/existing/shared/load.lock
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash dense-profile.sh batch-repeat batch
python3 -B dense_batch.py raw/profile-batch-repeat.log
python3 -B lock.py bash dense-profile.sh race-repeat batch-race
python3 -B -m unittest dense_batch_test dense_profile_test
```

The last command checks the saved logs. The Python parent holds flock
through cleanup. The two disposable containers use network none, cached
images with pulls forbidden, and only a local socket for PostgreSQL.
The existing monitor guards host and VM space at 13 GiB, host memory at
15%, VM available memory at 1 GiB and full memory PSI avg10 below 5%.
The campaign includes vet, build and the dense tests. The additional
race mode runs TestBatch cases without the delivery overlay or profile
tag. The instrumented copy of the binding has a nil hook in that mode.
The repository-wide mise check could fetch dependencies or start other
services and is outside this offline experiment.

Use `-batch` on the experimental Gateway from [DENSE](DENSE.md) to opt
in. Direct remains the default. The direct transaction is kept intact
as a control. Pull, ACK, clients, API and persisted format are unchanged.
The queue limits apply after ordinary command validation. ResourceExhausted
indicates a full local queue. On SIGINT or SIGTERM the opt-in server
refuses further writes with Unavailable and drains accepted writes before
HTTP shutdown. A process crash discards waiting work. Resolve uncertain
writes on either endpoint using the same route, ID and payload.

Each nonempty queue has one drainer, with no timer. The lock only guards
local admission and removal. Each request owns a buffered reply and a
private protobuf copy. Cancellation before selection skips the member.
After selection the bounded FDB retry loop can continue without the caller.
A canceled peer cannot abort the group. Conflict retries reconsider all
members, including matching outcomes from an unknown commit. The counter
changes once by the number of newly committed events. Empty successes and
rejections check the head and store outcomes. Encoding, expectation and
ID errors stay local to each member. An exhausted storage retry fails
the group with Unavailable. A hot stream can block later requests on its
shard, and repeated conflicts on any member can delay all its peers.
The count and wire limits bound each group, not total HTTP memory.
Many busy shards can still consume substantial memory.

The arm ID gives rate, index, layout, mode and Gateway count. Each arm
has a fresh domain, source and subscriber. One Go process contains the
driver, generated command clients, one reactor and one or two loopback
HTTP servers with distinct Gateway objects. With two, slot i selects
(i + floor(i/64)) mod 2, switching endpoints on each uniform shard
rotation. Both use the same FDB client runtime and database. The reactor
uses endpoint zero. The group shares two CPUs and 2 GiB with one SSD
FDB process. PostgreSQL has one CPU and 512 MiB. Databases accumulate
earlier arms. No warmup. Reverse order only partly controls drift.

After drain, replay each successful generated AddItem through the other
client when present. Require the original state, version and token with
zero additional decision commits. Run the complete #32 FDB namespace
and SQL reconciliation after replay. Replays and audits are outside the
latency and resource windows. A canceled final Pull may finish after
the resource sample. Join HTTP handlers before summarizing probes.

Scheduled, queue and ACK lag columns give nearest-rank p95/p99 in ms.
Scheduled includes start delay and retries through the command response.
Queue measures admission to dispatch before the first FDB attempt,
excluding validation and cloning. Width is commands per dispatched
transaction group, excluding retries. Widths in the log counts groups
by size. Attempts and 1020 count actual FDB command commits and conflicts,
including retries. ACK lag starts at the successful attempt's event
timestamp and includes commit, delivery, SQL and ACK. It excludes
earlier retries and queue time. Late and busy count missed arrivals.
See the campaign (`raw/profile-batch-final.log`) for microseconds, ACK RPC
times, in-window completions, checkpoints audited by shard count and drain.

## Observations

| Arm | OK | Late/busy | Scheduled ms | Queue ms | Width | Attempts | 1020 | ACK lag ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| b03200UD1 | 256 | 0/0 | 5.73/8.96 | – | 1.00 | 256 | 0 | 36.66/42.31 |
| b03201UB1 | 256 | 0/0 | 6.12/9.40 | 0.00/0.01 | 1.00 | 256 | 0 | 36.39/42.51 |
| b03202HD1 | 256 | 0/0 | 6.69/9.64 | – | 1.00 | 256 | 0 | 36.42/41.88 |
| b03203HB1 | 256 | 0/0 | 6.20/8.46 | 0.00/0.01 | 1.00 | 256 | 0 | 36.21/38.64 |
| b03204HB1 | 256 | 0/0 | 5.82/10.75 | 0.00/0.01 | 1.00 | 256 | 0 | 36.09/46.78 |
| b03205HD1 | 255 | 1/0 | 7.54/22.29 | – | 1.00 | 257 | 2 | 36.30/40.30 |
| b03206UB1 | 256 | 0/0 | 6.15/9.68 | 0.00/0.06 | 1.00 | 256 | 0 | 35.69/42.27 |
| b03207UD1 | 256 | 0/0 | 6.11/17.72 | – | 1.00 | 256 | 0 | 36.94/42.24 |
| b03208UD2 | 256 | 0/0 | 6.97/21.28 | – | 1.00 | 256 | 0 | 37.32/67.90 |
| b03209UB2 | 256 | 0/0 | 5.38/19.43 | 0.00/0.01 | 1.00 | 256 | 0 | 35.95/43.61 |
| b03210HD2 | 256 | 0/0 | 7.73/15.64 | – | 1.00 | 256 | 0 | 37.03/43.20 |
| b03211HB2 | 256 | 0/0 | 8.13/18.68 | 0.01/0.05 | 1.00 | 256 | 0 | 37.42/48.41 |
| b03212HB2 | 256 | 0/0 | 7.69/17.05 | 0.00/0.01 | 1.00 | 256 | 0 | 37.12/51.60 |
| b03213HD2 | 256 | 0/0 | 6.29/8.67 | – | 1.00 | 256 | 0 | 37.30/41.95 |
| b03214UB2 | 255 | 1/0 | 6.22/13.68 | 0.00/0.01 | 1.00 | 255 | 0 | 36.02/41.21 |
| b03215UD2 | 256 | 0/0 | 5.74/8.98 | – | 1.00 | 256 | 0 | 36.69/40.19 |
| b51200UD1 | 4079 | 17/0 | 7.63/26.07 | – | 1.00 | 4079 | 0 | 303.59/449.71 |
| b51201UB1 | 4095 | 1/0 | 4.28/7.14 | 0.00/0.00 | 1.00 | 4095 | 0 | 223.28/256.23 |
| b51202HD1 | 4088 | 2/6 | 255.03/1671.18 | – | 1.00 | 9912 | 5824 | 13.91/23.75 |
| b51203HB1 | 4095 | 1/0 | 4.73/9.59 | 0.71/2.06 | 1.02 | 4008 | 0 | 11.29/22.13 |
| b51204HB1 | 4096 | 0/0 | 5.04/8.52 | 0.77/1.92 | 1.02 | 3998 | 0 | 11.40/19.58 |
| b51205HD1 | 4075 | 21/0 | 99.09/572.13 | – | 1.00 | 8091 | 4016 | 11.92/22.82 |
| b51206UB1 | 4094 | 2/0 | 4.03/6.88 | 0.00/0.01 | 1.00 | 4094 | 0 | 230.54/282.64 |
| b51207UD1 | 4096 | 0/0 | 4.07/6.30 | – | 1.00 | 4096 | 0 | 232.13/316.15 |
| b51208UD2 | 4094 | 2/0 | 4.13/8.19 | – | 1.00 | 4094 | 0 | 227.06/272.73 |
| b51209UB2 | 4095 | 1/0 | 3.56/5.60 | 0.00/0.01 | 1.00 | 4095 | 0 | 210.84/249.78 |
| b51210HD2 | 4096 | 0/0 | 129.12/874.89 | – | 1.00 | 8736 | 4640 | 12.58/22.76 |
| b51211HB2 | 4095 | 1/0 | 31.23/57.40 | 23.81/50.69 | 1.24 | 3851 | 556 | 30.64/37.50 |
| b51212HB2 | 4096 | 0/0 | 36.40/94.44 | 28.43/86.57 | 1.25 | 3825 | 554 | 32.20/37.20 |
| b51213HD2 | 4078 | 18/0 | 120.99/760.24 | – | 1.00 | 8260 | 4182 | 13.61/22.73 |
| b51214UB2 | 4094 | 2/0 | 5.64/11.39 | 0.00/0.01 | 1.00 | 4094 | 0 | 260.86/403.31 |
| b51215UD2 | 4094 | 2/0 | 5.60/12.08 | – | 1.00 | 4094 | 0 | 278.75/361.78 |

## Decision

Keep the experiment opt-in. Only the single-Gateway concentrated stress
case passed every paired gate. The 69,632 offered slots produced 69,554
successful Adds (69,441 in window), 72 late skips, six busy skips and
zero command errors. All 69,554 replays matched without another commit.
All 32 namespace and projection audits passed, including 69,554 receipts
and 139,108 units. No gaps, stray keys, active grants or delivery errors.
There were 87,518 command commit attempts, 19,774 conflicts and zero
other commit errors.

- **H at 512/s, one Gateway.** Scheduled p95 fell 98.14% and 94.92%.
  Misses fell from eight to one and from 21 to zero. The two windows
  completed 8,098 direct and 8,189 queued commands before their deadlines.
  Conflicts per success fell from 9,840/8,163 (1.21) to zero. Only
  140 of 8,006 dispatched groups held multiple commands, maximum six.
  Serializing local commits is a plausible explanation for much of the
  improvement. A width-one queued control would isolate the incremental
  value of combining requests. ACK lag p95 also decreased both times.
- **H at 512/s, two Gateways.** Scheduled p95 fell 75.81% and 69.92%.
  Conflicts fell from 8,822/8,174 (1.08 per success) to 1,110/8,191
  (0.136). There were 78 full groups of eight. The two windows completed
  8,136 direct and 8,187 queued commands on time. Aggregate misses fell
  from 18 to one, but the first pair went from zero to one late skip.
  This fails the no-increase rule even though timing noise could explain
  one slot. Queue p99 reached 86.57 ms. ACK lag p95 rose from 12.58 and
  13.61 to 30.64 and 32.20 ms. ACK RPC p95 itself fell from 2.51 and
  2.43 to 2.14 and 2.16 ms. The lag increase includes the rest of the
  delivery path.
- **U at 512/s.** All groups were singletons. Queue p95 was 2 µs.
  P95 reductions with one Gateway varied from 43.93% to 1.01%, with
  two additional late skips and p99 up from 6.30 to 6.88 ms in reverse.
  Two Gateways improved p95 by 13.79% then regressed by 0.88%. No
  conflicts. Uniform ACK lag p95 remained 211–304 ms across modes.
- **32/s.** Every queued group was a singleton. Queue p95 was 3–5 µs.
  Uniform p95 worsened by 6.77% and 0.62% at one Gateway and by 8.37%
  in the two-Gateway reverse pair, which also missed one extra slot.
  Concentrated p95 worsened by 5.25% and 22.33% with two Gateways.
  Neither topology consistently reached the concentrated latency gate
  at this rate.

The monitor (`raw/profile-batch-final.monitor`) sampled minima of
24,301,828 KiB host and 959,089,448 KiB VM free space, 45% host memory
and 3,129,564 KiB VM available memory. Peak full PSI avg10 was 0.72%.
Short excursions between samples remain possible. No saturation,
sustained capacity, multi-host availability or movement claim. A failed
FDB cluster can block the whole cell. Adding Gateways leaves the layout
intact and reintroduces competition. Changing the shard count still needs
a fenced migration preserving original positions and outcomes.

## Validation notes

The first build failed on the missing batch API after adding tests.
The race run (`raw/profile-batch-race.log`) covers eight cases including
an explicit 1/8/1 burst split, mixed invalid records and outcomes, a
competing commit changing an expectation, injected 1021 after a real
commit, a full queue, queued and in-flight cancellation, drain, exhausted
storage and two HTTP endpoints racing IDs and appends. The burst test
was added after the measured binary was built. The application process
loss test still uses direct mode. No forced OS crash of a batched Gateway
or real network partition was tested.

An initial campaign was stopped during the first arm to join pending
Pull handlers before reading statistics. Only the fresh eight-second
campaign above is scored. Its Go suite ended in PASS with all 32 audits
and replays. I edited the running shell script to add race mode, causing
Bash to reread part of the file after the monitored test finished.
The wrapper exited 127 during that extra shell processing. The EXIT
trap ran and the independent log checks passed. A separate
one-second smoke run (`raw/profile-batch-smoke.log`) exercises the final
wrapper with `batch-smoke`. Its timing is excluded from the comparison.
See also the race monitor (`raw/profile-batch-race.monitor`) and
smoke monitor (`raw/profile-batch-smoke.monitor`).
