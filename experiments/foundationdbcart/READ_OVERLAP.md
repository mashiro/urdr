# Paired read timing in saved first-attempt traces

## Before analyzing ID pairs on 024f203

Use only the two completed FIRST arms in [#47](FIRST_ATTEMPT.md).
Within each trial and H or U use all successful commands with no
commit retries. Rank by scheduled monotonic ns descending, slot
ascending, and compare ceil(n/100) with the rest as in #47. No pooling.
Retain skips, retries and the pressure stop. This is a diagnostic.

* For each RPC define elevated as strictly above its own nearest-rank
  p95 among the rest of that cell. Predict both RPCs are elevated on
  a majority of the original slow IDs. Reject on any miss. Show both,
  Lookup alone, History alone and neither for both groups. Repeat with
  p99 and separately for Gateway methods and summed outside edges.
* For each original slow ID compare each method and each outside sum
  with its respective normal median. Keep signed differences. Predict
  Gateway excess exceeds outside excess for the two RPCs together on
  a majority of slow IDs per cell. Reject on any miss.
* Model two unchanged RPCs starting together for free. Save the
  shorter full RPC on each ID. Separately overlap only the two method
  bodies, retaining both sets of edges. Re-rank all clean IDs for each
  case and report nearest-rank p95/p99, original tail replacements and
  the new p99 slot. Predict at least 10% lower scheduled p99 even with
  method-only overlap. Reject on any miss. Do not use the sum of these
  two bounds, extrapolate to throughput or infer an implementation win.

## Decision

**The two reads can be slow on the same ID, but separate outliers
matter.** Reject the majority prediction for full RPCs. F1 H has
9/21 both elevated and 8/21 History alone. The largest Lookup and
History method durations belong to different commands in every cell.
The signed method excess prediction holds in this sample. Reject the
10% method-only prediction on F0 U. These observations cannot establish
a parallel speedup or a width effect.

F0 and F1 are the empty template, adjacent layout, widths one and two
in that order, one instrumented trial each. H combines the two hot
phases. U is uniform. Reuse the [original stop and audit](FIRST_ATTEMPT.md).
The two trials had 10 and 5 late unsent slots and no busy skips.
Exclude 43 and 18 retried H IDs (75 and 29 failed commits with 1020).
U had none. Clean here means one observed command commit attempt.
Read transaction retries are invisible. Of 6,129 traced successes,
6,068 qualify. No timing repair, imputation or replacement.

### Same-ID tests

Counts in the original slow group. The four middle RPC columns use
each RPC's own normal p95. The last three columns show joint counts
using normal p99 for RPCs and normal p95 for each of the other cuts.

| cell | slow / clean | both | Lookup only | History only | neither | both p99 | both methods | both edges |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| F0 H | 20 / 1998 | 14 | 2 | 2 | 2 | 9 | 12 | 15 |
| F0 U | 11 / 1021 | 7 | 2 | 2 | 0 | 3 | 7 | 6 |
| F1 H | 21 / 2025 | 9 | 2 | 8 | 2 | 7 | 7 | 11 |
| F1 U | 11 / 1024 | 7 | 1 | 2 | 1 | 4 | 7 | 3 |

Among normal IDs both RPCs exceeded their p95s on 16/1978, 9/1010,
14/2004 and 10/1013. Conditioning on high total latency selects
large components, so this is descriptive. The stricter p99 test
finds no majority in any slow group. On every slow ID in each cell
the sum of the two method deviations exceeded the sum of the two
outside deviations. This compares durations with their own normal
medians. Component medians need not add to the total median.

The original calls on one ID are serial. For each RPC the method
interval is entry to deferred exit in the Gateway. The outside sum
is App call site to method entry plus method exit to App return.
It includes construction, coding, transport, scheduling and hooks.
The method includes validation, FDB and Go scheduling. Neither cut
measures pure network or database time.

A post hoc check illustrates why pairing matters. F1 H slots 188
and 187 had the longest Lookup and History methods respectively.
Their actual monotonic method intervals overlap across commands for
59.6165 ms, the entire Lookup method on 188. This cannot identify
a common cause. The other three pairs of maxima did not intersect.
On 188 the two RPCs took 60.498 and 4.940 ms. On 187 they took
5.173 and 65.541 ms. Even perfect overlap could hide only 4.940
and 5.173 ms respectively, despite both IDs clearing both p95s.

### Fixed-duration accounting

For each clean ID let T be scheduled duration, L and H the two full
RPC durations, and G and J their method durations. Replace T with
T − min(L,H) or separately T − min(G,J). Keep all other spans
including the gap between calls. No setup, cancellation or contention
cost. These are optimistic bounds for overlapping those exact spans
at fixed durations. They do not bound a redesign that removes work.
Re-sort the entire same denominator, including the original normal
group. Values below are nearest-rank µs truncated after ranking.
Replacements count new IDs in the top ceil(n/100) for RPC / method.

| cell | observed p95 / p99 | RPC p95 / p99 | method p95 / p99 | p99 reduction % RPC / method | replacements |
|---|---:|---:|---:|---:|---:|
| F0 H | 5864 / 10467 | 5289 / 9030 | 5416 / 9179 | 13.73 / 12.31 | 2 / 2 |
| F0 U | 4812 / 8932 | 4308 / 7988 | 4473 / 8284 | 10.57 / 7.25 | 1 / 1 |
| F1 H | 5586 / 9707 | 4840 / 8237 | 5039 / 8705 | 15.14 / 10.32 | 1 / 1 |
| F1 U | 4801 / 7572 | 4265 / 6518 | 4408 / 6797 | 13.93 / 10.24 | 1 / 1 |

### What can overlap

* [Command.execute](../../command.go) resolves identity, authorization
  and request fingerprint first. [executeRemote](../../cluster_client.go)
  looks up a prior outcome on retries or with a nonempty fingerprint.
  A generated key without a fingerprint can skip the first lookup,
  leaving nothing to overlap. In #47 each new stream had an explicit
  ID, no external loader and one initial history page. Both call inputs
  can be prepared early here, subject to prefix validation.
* A lookup hit bypasses external loading and the latest fold.
  [saved](_dense/gateway.go) checks name and payload, rejects ID reuse
  and marks replays. A saved rejection returns its error and details
  without reading history. A successful replay needs the original
  version, even if a later event exists. A positive pinned version
  bypasses the latest prefix. Version zero maps via at to noVersion
  and [foldAt](../../stream.go) returns empty state. A replay read
  retries Unavailable within the remaining budget. Speculative latest
  reads may add a head and range on hits, rejection, mismatch or
  lookup failure, followed by a pinned read on success. Discard stale
  or incompatible replies and preserve lookup error precedence.
* On a miss the optional external load runs once before fold. Keep
  that ordering for loaders. A latest fold depends on its cached
  prefix, asks the owner for the head, then pins subsequent pages.
  Dense ReadHistory waits for the head before deriving the bounded
  range and uses a 32-record limit. The probe cannot separate these
  waits or quantify extra physical reads. Independent RPCs may see
  different read versions. Do not apply speculative state, populate
  caches or invoke decision code before validating the result.
  Expected-version checks, decisions and commit depend on the fold.
  Commit checks saved outcome before stale version and can itself
  return a replay. Aborted or unavailable commits restart with lookup.
* The earlier [private client patch](command.patch) adds optional
  after_version and a History response to LookupDecision for commands
  without a loader. It uses the page only on a matching stream and
  starting prefix within that attempt. [The trial service](_trial/service.go)
  issues outcome and optional head Gets together in one ReadTransact.
  It resolves the outcome first. On a hit the head may be wasted,
  but no speculative range is required. On a miss it awaits the head
  and requests up to 256 records if needed. This can remove an RPC
  and share a read version. It cannot overlap the dependent range
  with the outcome check as the full-RPC model assumes. The dense
  wire contract has no such fields. The separate [optimistic AddItem
  experiment](OPTIMISTIC_ADD.md) instead tried skipping the lookup
  with a nonempty cached prefix, absent on these new streams.

### Limits and next test

Only two probed trials survived before the VM pressure stop. The
controls lack paired RPC ticks and whole-arm p99 changed direction
with instrumentation. No traced reversed order, retained template,
stride layout, replay timing, loader, long history or read-future
breakdown. No estimate of wasted bytes, independent-server clock
offsets, CPU contention or concurrent RPC latency. Keep the original
clock, pressure, four-repeat, stability and adoption failures.

A future authorized comparison should isolate serial, parallel and
combined implementations under matched restored templates, layouts,
both orders, steady phases and probe-off controls. Check pinned replay
including zero, lost replies, rejection, mismatch, cancellation,
external loads, prefix changes, pagination and racing writers before
load. Count extra reads, bytes, canceled work and retries. Separate
head, outcome and range waits. Require all original replay and durable
audits, stable repeats and no regression in unsent slots, write and
ACK tails or CPU gates before interpreting an implementation result.

### Reproduce offline

Run from this directory with assertions enabled. The first report
should reproduce byte for byte. No services or new runs are needed.

```sh
python3 -B -m unittest read_overlap_test first_attempt_test event_timing_test write_tail_test
python3 -B first_report.py raw/profile-firsttime.log --pressure-stop | cmp - raw/firsttime-report.log
python3 -B read_overlap.py --all-ids
```

All durations are ns in stdout. CELL identifies trial, phase and count.
NORMAL gives count and medians in Lookup, History order for RPCs,
methods and edges. JOINT gives percentile, cut, two thresholds then
the four counts in table order for slow and normal. MAX_METHOD gives
slot and duration for each maximum then their intersection. ID and
SLOW give slot, observed, RPC-adjusted and method-adjusted times,
six values in NORMAL order and six signed deviations. Omit --all-ids
for slow rows only. RANK gives p95, p99, p99 slot, replacements and
p99 reduction percent. SAVING gives p50/p95/p99 of individual savings.
