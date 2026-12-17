# Full prefetch repeatability at a5f372e

## Frozen plan

The saved direct hot controls at 512/s gave 3802/4091 (#32), 4088/4075 (#33 batch)
and 3841/4011 (#33 width) with one Gateway and one name. With two
names #34 HF2 gave 4053/3404 and #35 HF2 4045/3100. Only #35 YF2
ran HUH (7830/10971, 9896/13479 conflicts, 32/0 throttled periods).
These are clues across different campaigns, not pooled controls.

Repeat YF2 only. One new pair of databases, no warmup. Run high,
low, low, high twice. High is 512/s, low 128/s (quarter load, still
1024 samples per phase). Each arm uses a fresh namespace, App,
Gateway and subscribers on the same servers, retaining earlier data.
Use the same 64 outstanding cap, direct commands, full prefetch,
two names and three contiguous eight-second phases as #35.
No other test before the first arm. Preserve every slot and original
gates in ADAPTIVE_PULL.md. No candidate decision in this experiment.

* If CPU quota exhaustion drives collapse, throttling should coincide
  with or precede late starts, full slots and backlog. Sustained busy
  seconds with neither current nor previous throttling challenge
  necessity. Check VM PSI and memory for competing explanations.
* Hot counter contention predicts higher conflicts per successful
  commit in H than U and higher write tails as slots fill. Busy U
  without retries after boundary carryover challenges this explanation.
* Delivery pressure predicts rising unacknowledged commits with long
  lag even where writes stay fast. Flat queues during prolonged stalls
  weaken it. Lower load should reduce misses and tails. Check early
  and late pairs for order or accumulated state drift.

Require matching configuration, complete timings, slot conservation,
zero errors, exact replay, FDB and SQL reconciliation and no resource
guard violation for usable controls. Report all arms even on failure.
Call a rate stable for future comparisons only if success spread is
at most 1% of offered slots and max/min at most 1.2 for each of
scheduled write and both event lag p95/p99 across all four arms.
Use phase ranges to expose hidden drift. This is a repeatability
screen only. If throttling overlaps busy misses in at least two high
arms, test a shorter quota period at identical CPU rate on the shared
test container, repeating the order on fresh servers if supported.

## Reproduce offline

From this directory with the existing shared lock path in LOAD_LOCK,
the local module cache and cached arm64 images urdr-fdb748 (b2c50fa27daf)
and postgres:19.0 (4ea94de574c1), use a new log suffix for each run.

```sh
test -f "$LOAD_LOCK" || exit 1
python3 -B -m unittest variance_test || exit 1
SHORT_PERIOD=0 python3 -B lock.py bash dense-profile.sh repeat-aa variance \
  >raw/repeat-aa-wrapper.log 2>&1 || exit 1
python3 -B variance.py raw/profile-repeat-aa.log
```

The exclusive host flock spans build through teardown. The launcher
uses no network, no image pulls, offline Go 1.27.5, a read-only module
cache and a private binding overlay. A new socket volume connects the
2 CPU, 2 GiB driver/App/Gateway/FDB container to PostgreSQL 19 (1 CPU,
512 MiB). The test has GOMAXPROCS=2. FDB 7.4.8 starts single SSD with
128 MiB cache. Both databases start empty. All arms use the same test
binary and live servers with no reset of caches or earlier data. Each
prior success leaves one event and two SQL receipts. The same cart
sequence repeats within rate under distinct equal-length prefixes.
Earlier #35 data and the preceding mix of layouts are absent.
Names end in 0 and 1. Each projects durably before ACK. The default
quota is 200 ms per 100 ms. SHORT_PERIOD=1 requests 40 ms per 20 ms
for this test container only.

The monitor checks every roughly three seconds during build and load.
It stops below 13 GiB free on either disk, below 15% host memory free,
below 1 GiB VM available or at 5% VM full memory PSI avg10. No global
changes. Other Docker workloads can share the VM.

## Reading the logs

Raw (`raw/profile-variance.log`) · seconds (`raw/variance-report.log`) ·
guards (`raw/profile-variance.monitor`) · wrapper (`raw/variance-wrapper.log`)

WINDOW gives retained successes, CPU period and maximum absolute
sampling offset in µs excluding the final stop sample. Rows 0–7,
8–15 and 16–23 cover H, U and H. Subsequent rows include drain.
Resource deltas span actual sample timestamps. Inflight is occupied
command slots at the right edge. PSI is VM-wide some stall time,
separately for CPU, I/O and memory. CPU accounting combines all
processes in the test cgroup. SQL CPU counters are in the slower
monitor. The first snapshot runs after the start clock begins.

Late and busy use due time. Start delay uses actual dispatch time.
Write uses completion time and measures from due time. Conflict counts
FDB 1020 commit returns. Commit counts successful decision returns.
Pending is cumulative observed commits minus acknowledged records
per name. This is an estimate at bin boundaries since callback timing
may differ from visibility. ACK lag uses ACK completion time and
includes time since final record creation. Triples are count and
nearest-rank p95/p99 in µs. Empty triples have zero counts.
A slow H command can finish in U. PHASE instead groups by scheduled
identity, reporting successes, late, busy, write and both lag percentile
pairs. RESULT reports whole-arm successes and the same pairs before
misses, retries and throttle counts. Overlap counts busy misses in
seconds with throttling. Clean counts busy misses in seconds with
none in this or the preceding second. These coarse overlaps do not
establish which event happened first. Instrumentation adds shared
locking and reads to all arms.

CLOCK aggregates the two H wall intervals together and U separately,
excluding drain. It reports conflict and successful commit returns,
peak sampled pending counts and the range of end-of-second inflight.
Use PHASE for scheduled write comparisons. Per-second percentiles
cannot be averaged into arm percentiles.

## What changed since #35

Counting earlier ARM successes in #35 (`raw/profile-adaptive.log`)
gives 103,296 and 153,804 before its respective YF2 arms. Even this
entire new campaign offers only 61,440 slots. The earlier severe
case lost 2,553 busy slots in the first H alone. U then lost 227 late
and 67 busy slots and its scheduled p95 reached 78.284 ms. In the
other order U lost four late and zero busy slots with p95 7.119 ms.
The larger retained database in the second case did better. A simple
monotone penalty from event count alone cannot explain that ordering.
The old before/after counters cannot locate the 32 throttled periods
relative to the misses. Load history, background work, scheduling
and data size remain confounded. A follow-up on accumulation should
separately prepare matched retained namespaces on fresh databases,
reverse the preparation order across pairs and measure YF2 with the
same instrumentation after an identical settling interval.

The compile red (`raw/variance-red-wrapper.log`) exercised the missing
timeline. The scored wrapper builds and vets the tagged package,
runs only TestVariance and TestVarianceBins and leaves the original
profile schedules unchanged. Python tests cover the stability boundary,
queue carry and drain, guard rejection and missing or duplicate audits.
The repository-wide check would install absent console dependencies
and run separate Compose services, outside the offline constraints.

## Examples of different stalls

In arm 00 second 2, 100 busy slots coincided with 63 commands still
in flight at the sample, 745 conflicts for 411 commits, write p95
1,451.351 ms and only 3/2 pending ACKs. In second 11 there were
two commands in flight, zero conflicts, write p95 5.079 ms, 81/83
pending and event lag p95 345.341/341.484 ms. The first U second
still included slow H completions. These observations support separate
hot write and uniform delivery pressure.

Even low arm 05 saw a burst in second 19. There were 117 conflicts
for 127 commits and write p95/p99 of 131.188/355.330 ms with six
in flight, three pending per name, start p95 1.079 ms and no quota
throttling. VM CPU some PSI consumed 77.521 ms in that interval,
rising to 111.629 ms in the next while conflicts fell to 56.
The shared cgroup used 1.614 CPU seconds in second 19. The direction
of causality between competing work and retries is unresolved.

Low arm 06 second 7 reached 355 conflicts for 114 commits and 30
in flight with zero throttles. Its single throttled period (6.743 ms)
occurred in second 8, after that burst. The second 8 write p95 was
947.810 ms on completion time while scheduled U p95 was 15.590 ms.
The 54/53 pending records and 763.754/746.260 ms lag p95 in that
second show why crossing the transition matters.

## Decision and repeatability

Neither rate passes the frozen screen. Keep full prefetch and all #35
gates. Use 128/s for admission and correctness checks only. Keep
512/s as a contention stressor. Neither supports a small tail-latency
claim from one pair. For the next comparison interleave identical
controls around each candidate and check their drift before drawing
conclusions. Preserve every result even when controls disagree.

Times below are ms. CPU is the sum of shared cgroup seconds over
the 24 offer bins. PSI is VM CPU some stall time divided by 24 s.

| Order | Rate | Prior events | OK | Late / busy | Write p95 / p99 | Lag 0 p95 / p99 | Lag 1 p95 / p99 | CPU s | PSI % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 00 | 512 | 0 | 11547 | 11 / 730 | 347.112 / 1972.537 | 285.878 / 379.665 | 285.519 / 377.376 | 29.25 | 3.02 |
| 01 | 128 | 11547 | 3066 | 6 / 0 | 5.827 / 10.798 | 37.842 / 80.397 | 37.995 / 80.540 | 13.43 | 1.98 |
| 02 | 128 | 14613 | 3072 | 0 / 0 | 5.952 / 9.573 | 39.460 / 92.118 | 39.639 / 90.605 | 13.36 | 1.98 |
| 03 | 512 | 17685 | 11143 | 10 / 1135 | 330.484 / 2173.398 | 283.456 / 348.748 | 283.313 / 348.330 | 29.48 | 3.02 |
| 04 | 512 | 28828 | 11375 | 32 / 881 | 265.285 / 2014.400 | 284.807 / 382.081 | 285.668 / 381.384 | 30.34 | 3.00 |
| 05 | 128 | 40203 | 3071 | 1 / 0 | 19.217 / 64.780 | 63.829 / 168.104 | 62.346 / 161.588 | 22.36 | 3.98 |
| 06 | 128 | 43274 | 3069 | 3 / 0 | 33.436 / 426.945 | 475.568 / 697.471 | 485.202 / 682.643 | 26.58 | 4.98 |
| 07 | 512 | 46343 | 9586 | 106 / 2596 | 421.324 / 2673.990 | 572.077 / 889.201 | 572.474 / 881.003 | 38.37 | 5.41 |

High success spread was 1,961/12,288 (15.96%). Low spread was
6/3,072 (0.20%), yet low write p99 varied by 44.6×. Both low
and high worsened late in the run as CPU consumption and VM CPU
pressure rose. VM I/O some pressure fell from 3.97% to 1.90% from
first to last high. Quota exhaustion is unnecessary for busy loss.
Only high 07 had any throttling (three periods, 12.235 ms total).
Just 294 of 5,342 busy misses coincided with throttling, 4,797
had none in the current or previous bin. The planned
two-arm trigger failed, so no quota change was run. We did not
reproduce the severity of #35 or isolate what changed CPU demand.

In 07 second 1 there were 64 late and 256 busy misses before the
first throttle in second 2. Second 12 had one throttle, 24 late,
zero busy, zero conflicts, 254 pending per name and ACK lag p95 over
one second on both. Across high arms the H clock intervals saw
1.88–2.15 conflicts per commit and U 0.003–0.006. All four U busy
misses fell in the first second of U in 07. Scheduled high H p95
ranged from 435.725 to 1,483.673 ms and U from 6.293 to 22.910 ms.
High U peak sampled pending reached 95–254 per name versus at most
eight in H. The hot counter still serializes writers. These local
samples provide no capacity or failure isolation guarantee.

All eight arms passed validation. Of 61,440 slots, 169 late and
5,342 busy were never sent. 55,929 succeeded, 55,680 by deadline.
109,678 attempts included 53,749 conflicts. Zero command, other
commit or delivery errors. Every success replayed with unchanged
token, state and version and no new decision attempts. Full namespace
reconciliation checked unexpected keys, outcomes, heads, histories,
contiguous counters and logs, both checkpoints and absence of grants.
SQL matched 111,858 receipts and 223,716 units. No projection or
command was expected for a skipped slot. ACK follows the independent
SQL commit and does not guarantee atomic effects across stores.

The scored wrapper exited zero and removed both containers and their
socket volume. Across 73 guard samples the minima were 24,746,056 KiB
host disk free, 45% host memory free, 2,980,656 KiB VM available and
958,859,756 KiB VM disk free. Peak full memory PSI avg10 was 0.18%.
Maximum sampling offset was 1.863 ms. The SQL throttle counter moved
from one to two over the campaign. The shared test binary SHA-256 was
`ce8750c4c1bfc9a26b2da47b9caf079e25668d1302719820e032c3b52578d73b`.
