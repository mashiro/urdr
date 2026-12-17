# Ordered predecessor windows

## Hypothesis and rejection criteria at c2a052e, before tests

The lane read precedes the log range. measuredPrefix already issues all
ordinary candidate history Gets before the first MustGet, then compares
every copy in order. For C valid candidates this is C Gets, C waits and
one issue wave after the range. Reordering those calls cannot remove a
wave. Even a copy beyond a future cut must match. Keep that barrier.
Issuing predecessors alongside copies could save a barrier but adds work
on bad copies. Preserve the [history check](BOUNDARY_COST.md).

On first issue let E count distinct eligible interior streams (first
occurrence, version above one) and K count checks through the first
foreign predecessor inclusive, or E if none. Sequential movePage costs
K Gets and K waves. Issuing all E costs one wave when nonempty but E-K
extra reads. For 31 adjacent moves this means 496 instead of 31 Gets
across the suffix, alongside 528 mandatory candidate copies.

Try the first check alone, then windows of four. For K positive expect
1 + ceil((K-1)/4) waves and min(E, 1 + 4*ceil((K-1)/4)) Gets. Zero for
K zero. Ordered waits stop at K. Charge extra keys and full stored
values even for unused futures. Expect 31 to 9 waves on a full local
or late-cut page, no extra Gets there or on adjacent moves, and up to
three extra conflict reads at other cuts. Reject the prototype for
exceeding these bounds, dropping required reads or conflict protection,
changing error precedence, ranges, retry, Ack or progress, or requiring
a new storage or wire contract. Keep opt-in only pending native evidence.

## Offline decision

Keep this as a test-only comparison. The [overlay](owner-test.sh) replaces
only the call on first issue under moveBoundary. The [prototype](_dense/boundary_pipeline_test.go)
runs in the same transaction, without snapshots for evidence, new writes,
goroutines or explicit cancellation. All public interfaces and deployed
defaults stay unchanged. The sequential control failed the wave assertions
for local, late and intermediate cuts before the change.

Reuse the [marker experiment's fixture](BOUNDARY_COST.md) without markers.
Move the last N of 32 streams, then deliver all second versions. Use 1 or
4096 bytes of data for version one and leave version two fixed. Count from
the first new Pull through the last nonempty Pull, excluding Ack work,
probes, lane reads, retries and commits. Each grant adds one log range
and one candidate issue wave. The range returns the same value bytes as
the candidate history copies below. Each copy key is 33 bytes here.

| N | Grants | Candidate Gets / value bytes | Predecessor Gets | Predecessor waves | Unused futures | Extra key bytes | Extra value bytes (1 / 4096) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 32 / 1408 | 31 | 9 | 0 | 0 | 0 / 0 |
| 1 | 2 | 33 / 1452 | 31 | 9 | 0 | 0 | 0 / 0 |
| 16 | 17 | 168 / 7392 | 32 | 20 | 1 | 33 | 42 / 4139 |
| 18 | 19 | 203 / 8932 | 34 | 22 | 3 | 99 | 126 / 12417 |
| 31 | 32 | 528 / 23160 | 31 | 31 | 0 | 0 | 0 / 0 |

The control uses 31 predecessor Gets and waves in every row. Both call
MustGet 31 times for predecessors plus once per candidate. A wave counts
a series of Get calls before waiting. Each MustGet can still block.
With no moves, range, copies and predecessor windows together take 11
dependent stages versus 33. With adjacent moves both take 95 stages.
Successful Acks separately repeat one range and one copy wave per grant
for 32 records total. Expiry reuses Active.End and repeats only the
granted prefix check. Neither path reclassifies.

The [model](owner_model/test_boundary_pipeline.py) also puts a boundary
at every other record. Two checks then need two waves, while a window
can issue five Gets. Across 16 grants this costs 74 Gets for 31 waits,
with zero waves saved. Reject unconditional adoption. The three-read
bound applies per issue and gives no fixed byte budget across retries.
Even an unused Get can add contention. The double records a point read
at issue and charges stored bytes without forcing a wait. It cannot
establish native conflict timing, transfer completion, RPC counts or
the effect of outstanding reads at commit. Elapsed test time says
nothing about FDB performance.

## Reproduce and gate

From experiments/foundationdbcart with cached dependencies only run

```sh
bash owner-test.sh -race -vet=all -timeout=60s -v
python3 -IB -m unittest discover -s owner_model
```

The fourth Go build runs Pull and Ack with the pipeline and repeats the
[move suite](MOVE_BOUNDARY.md) including skew, restart, stale and partial
tickets, legacy ranges and whole retry effects. Check point read sets
and ordered waits against the sequential classifier. Missing, malformed
or substituted required predecessors and mismatched candidate copies
even past the cut fail without advancing. Deleting a required predecessor
before commit forces revalidation. Corruption beyond the cut in an
unused predecessor does not affect this issue. Losing the last granted
copy prevents Ack. As before, a plausible forged predecessor with the
expected identity can evade structural checks.

Before any rollout, repeat the [native move gates](MOVE_BOUNDARY.md#native-work-before-rollout)
on independent replicated cells and replicated projection storage.
Compare identical serial and windowed workloads including alternating
cuts and large mixed payloads. Trace issue, readiness, ordered waits,
unused futures at commit, network bytes, conflicts, retries, transaction
age, throughput, blocked age and unaffected p95 and errors. Race writes
to required and speculative keys, cancellation, lease expiry, lost
replies and restarts. Audit grants, effects and progress against an
external ledger. Reject any safety difference, budget breach or absence
of sustained benefit under predeclared traffic mixes. This changes no
hot lane or counter, cannot unblock missing source effects, and still
requires fenced movement and retained delivery when adding capacity.
No native run was performed.
