# Adaptive dense Pull at 8378999

## Plan before implementation

Replaying the previous log (`raw/profile-pull.log`) through dense_pull.py
shows W fallback around 0.1% on busy uniform U and nearly 100% on hot
H. Light U and mixed M also miss often. After picking zero, the next
cursor starts at one, so a sustained zero backlog is expensive with W.

Try A starting at W. Four consecutive successful Pulls without a grant
in the first eight cyclic positions switch to full F. Count empty
responses as misses. Four consecutive first-eight grants restore W.
Four should filter isolated empty polls and occasional cold grants
while costing only four extra round trips for sustained misses.
Use final successes once in completion order per Gateway and name,
including while full. Ignore errors and intermediate attempts. Freeze
the choice per call. Keep the cursor CAS, selected lane conflict read,
prefix validation, grants and ACK/Passed unchanged. No shared state
between processes, durable changes or command batching.

Repeat #34's eight seconds per layout, 64 outstanding, direct commands,
32 and 512/s, U1 H1 H2 U2, plus M2 at 512/s. At 512 also run X2 (UHU)
and Y2 (HUH) as three contiguous eight-second phases without restart,
drain or reset between phases. For each rate run F W A then reverse
the complete list. Compare both candidates with the same F in each
triple. Compare the two F runs for drift. Use the same instrumented
App, Gateway, FDB and SQL as #34.

Keep [all #34 gates](DENSE_PULL.md) on steady layouts in both orders.
Reject any extra missed slots, errors or higher scheduled write p95
or p99, higher H ACK lag p95, or any busy U name missing 50% fewer
candidate Gets/event or 15% lower ACK lag p95 relative to F. Reject
any audit, replay, delivery or cold progress failure. Require M cold
ACKs in each half per name. For X/Y also reject extra misses or worse
write tails over the arm and require A to reach the intended mode
within one second of each phase start and stay there until its end.
Expect under 1% fallback per scan on steady busy H with A. Reject
at or above 1%. Report switch times including drain, phase effects
and F drift without adjusting thresholds or inferring causality.

## Decision

Keep full prefetch as the default. The adaptive policy passed 12 of 22
matched comparisons (3/8 light and 9/14 busy), fixed eight passed 9/22
(3/8 and 6/14). Both failed the all-pairs requirement. The policy
recognized the workloads, but the reduction in speculative Gets did
not consistently translate to better admission or latency.

* Busy U stayed narrow in all six name comparisons. Gets per delivered
  event fell 79.48–84.96% versus F. Five lag p95 reductions reached
  30.41–45.11%. Forward U1 reached only 9.42% (202.049 to 183.009 ms),
  skipped four slots versus one and raised scheduled write p95/p99
  from 3.979/6.870 to 4.188/7.383 ms. Fixed W reached 219.608 ms lag.
* Busy H switched once per name at 47.976–75.081 ms. W fell back on
  100% of scans versus 0.202–0.406% on A. Even so, forward H2 admitted
  4,028 versus 4,045 on F. Name zero lag p95 rose from 14.457 to
  14.816 ms (W 16.319). In reverse A passed, but F itself lost 945
  successes and its write p95 rose 499.410 ms between orders.
* At 32/s every A name switched once to F by 169.488 ms. All five
  failed light comparisons had higher write p99. Mixed and transition
  results also depended on order. See the report for each gate,
  both controls, missed slot categories, conflicts and F-to-F deltas.

Across 66 arms, 276,480 scheduled slots yielded 256,662 successes
(255,363 by deadline), 964 late and 18,854 busy skips. The 485,216
decision attempts included 228,554 conflicts. No command, other commit
or delivery errors. All 256,662 replays matched without new commits.
The 108 subscriber audits matched 461,708 receipts and 923,416 units.
There were 17,861,056 candidate Gets, 215,899 Pulls, 8,703 empty
responses and 207,196 ACK batches. No excess deliveries in scored
arms. The independent crash test below exercised redelivery.

The scored wrapper exited zero. Across 259 monitor samples minima
were 24,455,280 KiB host free, 958,659,392 KiB VM disk free, 46%
host free memory and 2,746,480 KiB VM memory available. Maximum full
memory PSI avg10 was 0.30%.

## Protocol and reproduction

Plan commit 09976cf. The experimental Gateway accepts `-pull-adaptive`
alone. No flag still selects F, and `-pull-window` alone selects W.
Both W and A's narrow mode issue eight adjacent pairs starting at the
existing cursor and wrap, then issue the remainder on a miss. F and A's
wide mode issue every pair in physical order. Both inspect in cyclic
order. If there are at most eight shards the first wave covers all.

A successful nonempty Pull is a hit exactly when the final selected
offset from that call's starting cursor is 0 through 7. Test this
independently of whether the cursor CAS succeeded. Empty successes
cannot reuse a selected offset from an aborted attempt. Only the final
successful response trains the policy. The per-name mutex orders
observations, including concurrent calls that began before a switch.
No mutex spans a database operation. A canceled call returning an error
does not train. The next call can observe a new mode without changing
the ongoing call's retries. The mode changes speculative reads only.
The durable grant still comes from the same tracked lane and prefix
checks. A Gateway restart loses its policy and cursor. Each name
retains a small in-memory policy until exit, with no eviction.

Run from `experiments/foundationdbcart` with #34's local arm64 caches,
Go 1.27.5, FDB 7.4.8 and PostgreSQL 19.0. Choose unused file stems
instead of overwriting evidence. Both Docker containers use network
none, cached images only and a shared Unix socket. The host Python
process holds the existing exclusive flock through teardown. Keep
the lock file. The wrapper samples host and VM disk space (13 GiB
minimum), host free memory (15%), VM available memory (1 GiB) and
full memory PSI avg10 (below 5%) about every three seconds. Short
spikes can escape detection. Repository-wide mise checks can fetch
dependencies and start other services, so they are outside this
offline run.

```sh
export LOAD_LOCK=/absolute/path/to/the/existing/shared/load.lock
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash dense-profile.sh repeat-race adaptive-race || exit 1
(
  python3 -B lock.py bash dense-profile.sh repeat adaptive
  rc=$?
  echo "exit $rc"
  exit "$rc"
) >raw/repeat-wrapper.log 2>&1 || exit 1
python3 -B adaptive_pull.py raw/profile-repeat.log
python3 -B -m unittest adaptive_pull_test dense_pull_test dense_profile_test dense_batch_test
```

The race run (`raw/profile-adaptive-race.log`) passed all eight adaptive
tests. Both the race and scored wrappers exited zero and subsequent
Docker inventories showed no new containers or volumes remaining.
All eleven Python validation tests passed.

The tests first failed to compile on the missing policy and flag
state. The first schedule test then failed at the second phase of X.
A one-second-per-phase smoke campaign passed all 66 Go arms. Its outer
shell printed an unexpected EOF after the suite when the script was
edited during execution. Its containers were removed. Only the
eight-second campaign counts. The smoke parser needed 32 rather than
64 expected U lanes for one second at 32/s.

## Reading the evidence

Raw campaign (`raw/profile-adaptive.log`), report (`raw/adaptive-report.log`),
monitor (`raw/profile-adaptive.monitor`), wrapper (`raw/adaptive-wrapper.log`).
IDs encode rate, index, layout, policy and subscriber count. The final
digit of each name identifies one subscriber. The driver, real Connect
AddItem, HTTP Gateway and single SSD FDB share two CPUs and 2 GiB.
SQL uses one CPU and 512 MiB. Fresh namespaces share one database
with prior arms retained. No warmup. One worker per name commits
SQL receipts and totals before ACK. Replays after drain must return
the original token, version and state with no new commit attempt.
The [full reconciliation](DENSE_WIDTH.md) checks every namespace key
and all projection receipts and totals, including no live grants.

Each command targets a fresh cart. Late means at least one period
behind schedule, busy means the 64 outstanding slots are occupied.
Scheduled write includes start delay and retries. Event lag spans
the final record timestamp through commit, delivery, SQL and ACK.
Tails use nearest rank. Phase metrics follow scheduled cart identity
even for late completions. Switch timestamps use elapsed wall time
from the arm start in microseconds in the raw log and ms in the
report. A starts narrow and alternates. Settling counts from the
phase boundary until the last entry into the target mode within that
phase, zero if already stable. Drain switches count in arm totals
only. X/Y share the same App, subscriptions, cursor, namespace,
command cap and pending work across boundaries.

Full counts wide scans. Fallback counts second waves divided by all
scans for percentages. Each attempt including retries or canceled
work contributes 16 candidate Gets plus 112 for full or fallback.
The count measures issued futures. Physical I/O can differ. Hits and FullHits count
successful first-eight grants overall and on full prefetch respectively.
The schedule and totals are independently checked in adaptive_pull.py.

## Distribution changes and contention

The table gives A's settling time in ms after each phase boundary for
names 0 and 1 respectively. The two orderings designate full first or
adaptive first. Each X name switched twice and each Y name three times,
including the initial H adjustment. All reached the target within
226.105 ms and stayed there until the next boundary. No drain switches.

| Layout | Order | First | Second | Third |
|---|---|---:|---:|---:|
| UHU | FWA | 0 / 0 | 188.112 / 226.105 | 58.102 / 49.356 |
| UHU | AWF | 0 / 0 | 225.821 / 94.053 | 22.821 / 25.163 |
| HUH | FWA | 62.459 / 59.236 | 24.621 / 27.702 | 192.500 / 175.637 |
| HUH | AWF | 69.702 / 57.820 | 58.325 / 62.902 | 201.792 / 174.659 |

Settling did not guarantee admission. For X, A missed 523 versus 24
slots on F in forward order and 445 versus 751 in reverse. For Y,
even F alone went from 7,830 to 10,971 successes in 12,288 slots.
Its late/busy misses were 424/4,034 then 12/1,305. The first YF
shared application/FDB cgroup was throttled for 32 of 252 CPU periods
(410.052 ms), the second for zero of 252. Event lag p95 for name zero
changed from 2,056.780 to 306.928 ms on F alone. The counters cannot
isolate the cause. Compare the report's per-phase tails before
interpreting aggregate results across changing contention.

On mixed A both names acknowledged 31 then 31 cold records in the two
halves forward and 26 then 26 in reverse. One further ACK per name in
each drain brought totals to 63 and 53 of 64 offered cold slots.
Maximum cold lag was 38.670 ms. Each name switched once by 69.340 ms.
Every admitted cold event reached both projections. This does not
establish a starvation bound.

## Correctness and limits

The scored TestApp started two adaptive Gateway processes. It lost
a command reply, crashed a consumer after its SQL commit before ACK,
checked Passed was false, then redelivered through the second Gateway.
SQL suppressed one duplicate for the interrupted name, zero for the
other. Both finished with four receipts, eight units and Passed true.
ACK only certifies urdr progress. Applications remain responsible for
deduplicating independently durable effects. Separate real FDB tests
cover a losing grant that retries to empty, cancellation, same-name
parallel polls, name and process isolation, generation fencing, rotation
and a wrapped offset eight miss followed by offset seven recovery.

The hot counter still serializes conflicting writers. Adding Gateways
neither splits its ownership nor transfers cursor or policy history.
A failed cell still blocks durable progress there. No persisted layout
changes or data migration are required. Shared VM drift, accumulated
data and two short orders per case limit attribution. This single
server test cannot establish host failure isolation or scale-out.
