# Same-event timing at 35b6c70

## Frozen before instrumentation

The raw #36 and #37 BIN rows do not preserve event identity. STATE
only gives SQL cgroup totals. Keep #37 settlement, age, guards,
audits and stability gates. Double each letter of FRRFRFFR into a
same-template pair. Use off/on then on/off alternating **within each
template**. One seed, one build, trace scored arms only. Include SQL
idle statistics in both. Reject the comparison on any missing
attempt, position, name, readiness, audit or guard failure. No
replacement trials. Require each of four cells to pass #37 before
interpreting overhead as repeatable. Flag a possible probe penalty
if all pairs increase scored CPU by over 5% or a given tail by over
20%. Keep all #35 adoption criteria. No candidate here.

Within each traced trial split by scheduled H (both hot phases)
and U. Rank scheduled write and each name's record-to-ACK separately.
Compare slowest ceil(n/100) with remaining successes. Predict retries
on a majority of slow H writes and a majority of their elapsed time
in failed attempts plus retry gaps. Reject as general explanation if
either fails in any trial. Inspect slow no-retry writes in both layouts.
Predict SQL projection dominates slow ACKs. Reject if its total
share is at most half in any trial/layout/name. Compare pre-Pull,
Pull, handler and ACK times per event including signed overlap.
Check whether maintenance statistics increase preferentially in
retained idle windows. Reject consistent maintenance activity if
any retained window lacks evidence. Counts cannot identify CPU cost.

## Offline reproduction

Use the existing shared host LOAD_LOCK, cached binding, local Go and
images from [#37](SETTLED_HISTORY.md). Run here with a fresh suffix.
Keep the host lock through build, load and teardown. Use only the
local Docker socket. Both containers use network none and pull never.
No image builds, package downloads, external services or host changes.
The same 13 GiB disk, 15% host memory, 1 GiB VM available and 5% VM
full memory PSI avg10 guards apply. Retain the wrapper and monitor.

```sh
test -f "$LOAD_LOCK" || exit 1
python3 -B -m unittest event_timing_test history_test variance_test settled_test || exit 1
EVENT_PAIRS=1 HISTORY_MODE=settled python3 -B lock.py bash dense-profile.sh repeat-events history >raw/repeat-events-wrapper.log 2>&1 || exit 1
python3 -B event_timing.py raw/profile-repeat-events.log >raw/repeat-events-report.log
```

The private build overlay adds a callback to the direct gateway
transaction. Only traced scored arms install it. The driver uses
the real AddItem command, one cart per slot, command ID once, real
loopback Connect, one gateway, full 64-lane prefetch, two reactors,
local FDB single SSD and independent PostgreSQL receipts. 64 command
slots, 128/s, HUH with 2 seconds per warmup phase and 8 per scored
phase. The paired schedule keeps the stopped templates and #37
probes. No server restart between phases. Each restore starts new
processes. Replay, namespace reconciliation and event output are
outside the scored interval. Off retains common instrumentation
including BIN, nil checks, idle statistics and readiness sampling.

## Reading the event data

EVENTS maps stream ID to rows. Scope all IDs and positions to the
trial. Slot is zero based, scheduled every 7,812,500 ns. Timestamps
are Unix ns from the same Go process unless specified. Row order
across goroutines need not match time order.

* late/busy gives due only. These offers never enter Execute.
* write gives due, Execute start, return, token and monotonic elapsed
  ns from due. The token must equal the successful log position.
* tx gives transaction callback entry, end of mutation preparation,
  commit return observation, FDB code and tentative position. Match
  by response pointer in the private binding hook. A losing attempt
  can propose another event's position. Never join by that value.
  The submit boundary includes returning to the binding and probe
  work. The interval to the next callback includes OnError, local
  accounting and rescheduling. It does not isolate a server backoff.
* pull gives subscriber, position, persisted record Unix **µs**,
  gateway Pull entry and return for the delivering grant. sql and
  ack give subscriber, position and entry/return of project (including
  pool, SQL statements and commit) and gateway Ack. Each batch shares
  its intervals. Event-weighted time is unsuitable for estimating
  server CPU. SQL commit precedes ACK. External writes and FDB
  progress remain independent and redelivery still needs receipts.

MATCH checks coverage, duplicate/missing names and positions, retry
counts and reconstructed whole-arm tails. Compare wall and monotonic
write duration for clock drift. The record clock truncates to µs.
Commit visibility may precede the observed return and Pull can be
in progress already. Retain signed differences. The client response
and delivery branches overlap. Never add write duration to ACK lag.

PART gives trial, layout, metric, cohort, count, retried count, negative
second component count, median total ms, marginal component medians
in µs and percentages of total elapsed ns in that cohort. Rank by
monotonic scheduled ns or original lag µs, breaking ties by descending
cart ID. Clean excludes retried events after ranking. TOP preserves
the ID, position, retries and individual components in µs. Medians
need not add. All shares use the same events in both numerator and
denominator.

* write components are dispatch, Execute to first callback, failed
  callbacks through commit return, retry gaps, final preparation,
  final commit wait and response. RETRY gives retried count, cohort
  size and combined failed/gap share.
* 0/1 components are final recording to commit observation, signed
  wait to delivering Pull, Pull, handoff, project, handoff and ACK.
  DELIVERY gives project share, commit observation to Pull return
  share and count of Pull returns before commit observation.
* Exploratory PRIOR intersects positive pre-Pull wait with earlier
  nonempty batches on that same sequential reactor. It reports shares
  of full lag in earlier Pull, project, ACK, intervening handoffs and
  uncovered time, followed by earlier plus own project share. The
  residual includes empty polls, the client's 30 ms remotePause
  after an empty response, transport and scheduling. No individual
  empty call or sleep was timed. Group identical batch boundaries
  once and reject overlapping batches per name.
* PG gives ready minus idle counters from pg_stat_io (reads, writes,
  hits by backend type, null treated as zero) and pg_stat_user_tables
  (autovacuum and autoanalyze counts). Updates can be delayed. The
  census itself uses a SQL client and contributes work.
* ON/OFF gives pair, template and ratios for scored shared test
  cgroup CPU, successes, scheduled write and both ACK p95/p99.
  These check disturbance only. Use [#36](PROFILE_VARIANCE.md) and
  [#37](SETTLED_HISTORY.md) for the remaining fields.

## Restart rule after the guard stop

The first launch stopped in restore 6 before warmup at 5.58% VM
full memory PSI avg10. Its first warmup also drained late. Preserve
the entire prefix for diagnostics. Retry the complete schedule once
from a new seed after three consecutive local readings below 1%
spaced ten seconds apart. Same binary inputs and limits, no reuse of
individual trials or pooling. Stop on another guard violation.

## First launch, incomplete

Raw (`raw/profile-event.log`) · report (`raw/event-report.log`) ·
monitor (`raw/profile-event.monitor`) · wrapper (`raw/event-wrapper.log`) ·
Go red (`raw/event-red.log`) · Python red (`raw/event-python-red.log`)

Reproduce the report with `python3 -B event_timing.py raw/profile-event.log`.
It intentionally exits 1 after reporting completed trials. The final
monitor row ends at the guard that stopped the launcher. Restore 6
reached initial census only. Do not use this prefix to estimate a
treatment effect. Trial 1 started scoring at age 64.02 s, beyond
63.75 s, after warmup with 128 conflicts and 806 ms drain. Trials
2–5 started at 63.18–63.22 s. All 20 completed probes passed.

| Trial | Cell | OK | Late | Conflicts | Shared CPU s | VM memory some ms |
|---|---|---:|---:|---:|---:|---:|
|1|F0|3072|0|76|13.23|158|
|2|F1|3072|0|18|12.27|52|
|3|R0|3072|0|9|12.31|68|
|4|R1|3066|6|15|12.91|87|
|5|R1|3068|4|137|15.73|836|

No scored busy loss or throttling. The two off/on pairs gave CPU
ratios 0.928 and 1.048. Scheduled write p99 ratios 0.503 and 1.276
moved in opposite directions. Neither pair establishes probe cost.
Trial 5 lacks its reverse partner. The seed lost 52 late and two busy
slots. All 39,946 seed, 3,840 warmup and 15,350 scored successes
replayed without additional attempts and passed both durable audits
(118,272 receipts across created namespaces). Restored seed data was
audited on creation only. Of 9,216 traced offers, ten late H slots
were never dispatched. All 9,206 successes and 170 conflicts matched
and 18,412 named deliveries joined with zero missing positions.
The largest wall versus monotonic discrepancy was 0.767 ms. 514
delivering Pulls counted by event and name started before commit
observation. None finished before it.

### Same-event comparisons

Medians in ms for the slowest 1% / rest. Each tail has 21 H or
11 U events, ranked separately by column. Retry count and share
refer only to the write tail. TURNS gives median and maximum other
nonempty grants starting strictly between observed commit and the
event's own Pull for that name. WAIT gives individual counts, both
lags and prior overlap components in µs.

| Trial | Layout | Write | Retried | Failed + gaps | ACK 0 | ACK 1 | Tail median turns 0/1 |
|---|---|---:|---:|---:|---:|---:|---:|
|2|H|18.68 / 2.84|10|51.8%|41.87 / 16.23|42.14 / 16.21|0 / 0|
|2|U|7.78 / 2.37|0|0%|95.21 / 16.75|96.48 / 16.58|11 / 11|
|4|H|17.02 / 2.67|10|21.1%|44.12 / 17.04|43.98 / 16.90|0 / 0|
|4|U|16.53 / 2.71|0|0%|134.39 / 18.63|134.25 / 18.54|16 / 16|
|5|H|108.41 / 3.09|21|84.0%|54.84 / 16.48|51.25 / 16.58|0 / 0|
|5|U|13.75 / 2.93|0|0%|189.85 / 21.64|172.21 / 21.58|23 / 20|

Reject retries as a general explanation. H rest retry counts were
1/2027, 5/2021 and 47/2023. In trial 5, c000056676 spent 43.00 ms
in five failed attempts and 209.35 ms between attempts. In trial 4
the slowest H write c000146986 had zero retries and spent 60.61 of
65.61 ms before the first transaction callback after dispatch. The
11 clean H tail events there spent 58.56% in that stage. Trial 2's
11 clean H events instead spent 52.01% in final commit wait.
U had no retries at all. Its slow writes spent 36–42% before the
first callback after dispatch and 38–45% in final commit wait.

Reject SQL dominance. H own projection accounted for 4.76–19.08%
of slow lag and U 0.19–0.38%. Adding earlier projections within
pre-Pull wait still gave at most 26.67% H and 11.18% U. U rest had
one median intervening grant per name in all trials. Earlier Pull
and ACK work together occupied 56–77% of U slow lag. H had zero
median intervening grants even in the tail. Its uncovered wait
share ranged from 15% to 55%, compatible with empty-poll sleep in
some cases. Other H time includes the delivering Pull itself.

In trial 5, U slot 1877 (c000106141, shard 21 sequence 14) wrote
in 2.72 ms without retry. ACK lag was 656.915 ms on name 0 and
24.899 ms on name 1. Name 0 served shards 22 through 63 and 0
through 20 before pulling sequences 14 and 15 together. Its
639.60 ms pre-Pull wait included 288.04 ms earlier Pull, 214.96 ms
earlier ACK, 80.89 ms earlier projection and 14.80 ms handoffs.
Name 1 served just three intervening grants. This is direct evidence
of a rotation delay on one sequential reactor.

Both tables advanced autovacuum and autoanalyze counts by one in
every idle window, including F. Autovacuum worker reads/writes were
10/2 in F and 76–77/5 in R. Hits were 636–638. SQL cgroup CPU was
35–42 ms in F and 152–183 ms in R. This supports greater maintenance
I/O with retained rows. It does not attribute CPU to a backend or
establish a link to scored latency.

The five-minute idle preflight (`raw/event-repeat-wrapper.log`)
did not reach the provisional 1% preference. The last five readings
were 1.23–2.97% and available memory exceeded 3,000,000 KiB.
Before the second launch revert that extra startup condition to the
existing #37 resource limits. Keep all stop and acceptance criteria.

## Second launch and decision

Raw (`raw/profile-event-repeat.log`) · report (`raw/event-retry-report.log`) ·
monitor (`raw/profile-event-repeat.monitor`) · wrapper (`raw/event-retry-wrapper.log`)

Same test SHA-256 on both launches. The second seed passed replay
and persistence checks for 39,946 successes (54 late). Its first
warmup passed for 768/768. The first score started at age 63.19 s.
The guard stopped it about 22 seconds later at 5.51% full memory
PSI avg10. No completed score, replay or audit for that interrupted
arm. Its partial successes and misses are unknown. The report exits
1 on this input as well. The two monitors have 186 and 65 complete
samples plus the terminal guard readings. Across both, observed
host disk stayed at least 23,916,492 KiB free, VM disk 958,461,336
KiB, VM available 3,096,796 KiB and host memory free 46%.
Both launches removed their containers and volumes.

**No qualified comparison.** Neither reverse pair completed. Keep
direct writes, full prefetch, all existing gates and the 128/s
diagnostic-only designation. The ranking below is for further
experiments on these local symptoms. No throughput, scaling or
failure-isolation inference follows from these five trials.

1. For U ACK latency, measure how much time a sequential subscriber
   spends on each grant before returning to another ready lane.
   Test reducing per-grant Pull and ACK work while preserving per-lane
   progress, durable receipts and fair rotation. The observed full
   turn and frequent intervening grants make this the strongest
   lead. For H, time empty calls and wakeups separately first.
2. For H writes, distinguish bursts of counter conflicts from slow
   first attempts. Trace client lookup, history and command RPCs
   inside the pre-callback interval before changing retry behavior.
   Sender delay, shared scheduling and FDB time remain confounded.
3. Defer SQL tuning for ACK tails. Background maintenance correlates
   with idle CPU. Its counters alone cannot explain which events
   were delayed. Do not weaken durability or disable maintenance.

A repeat needs a quieter VM and a complete reversed schedule under
the same guards. No changes to other workloads. Offline validation
included tagged Go build and vet, history tests on the completed
processes, 25 Python tests and regeneration of both diagnostic
reports. Repository mise check would run npm ci for absent console
dependencies and other services outside the local-only scope.
