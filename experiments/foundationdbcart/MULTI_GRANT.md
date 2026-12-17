# Several independent grants per Pull

## Before counting

Prediction for **prototype selection only**. In each full-observation
campaign separately, width two can eliminate at least 10% of all Pulls
(including empty calls in the denominator) and 25% of grants starting
with U records in every trial/name, using the strict grouping below.
Require both. For width four require the same floors and another five
percentage points of pooled all-Pull savings over two in each campaign.
Reject a width on any miss or missing denominator. Choose the smallest
passing width. These are engineering screens for material RPC headroom
given extra reads and conflicts, not statistical tests or adoption gates.

Compare 1/2/4 on the original serial sequence. Count the best disjoint
partition into consecutive calls matching the anchor's ordered Other
prefix, stopping at empties. Strict groups require all extra records'
observed commit returns before anchor issue, last ACK return strictly
within 9.75 s of selection, at most 32 records per lane and 32 total,
and 1 MiB of stored record values charging 64 KiB each. Always allow
the existing singleton path. Also show optimistic order-only and
count-only ceilings, a 2 ms commit margin and a 100 ms service budget.
Keep clock failures. Never use future calls as online selection inputs.

## Decision

**Prototype width two privately. Keep serial production behavior.**
The minimum strict savings across trial/name pairs were 16.00% of
Pulls and 38.96% of U grants in [#41](LANE_PROBE.md), 17.15% and
39.94% in [#43](WAKE.md). Four also cleared these floors (18.67% /
45.65%, 19.28% / 45.45%) but added only 3.51 and 2.86 points pooled.
Even two mainly helps the uniform phase. A single busy shard cannot
supply a second independent grant.

## Reproduce offline

Run here with Python 3 and assertions enabled. Tests first failed on
missing packing and prior-time functions. No services or installs.

```sh
python3 -B -m unittest multi_grant_test
python3 -B multi_grant.py
```

Use only mode 1, all eight trials of raw/profile-lanes.log and four
of raw/profile-wake.log, both names separately before summing within
each file. These are full **inspection** arms with one serial consumer
per name. Off has no evidence for other lanes. Eight-pair and helper
arms censor observations or change concurrency. Both layouts issue
128 snapshot Gets per scan. [_dense/spare.go](_dense/spare.go) observes
the unchecked cyclic suffix after primary prefix validation using
the grant clock and ready futures from the same transaction. Earlier
skipped lanes are outside the policy. No unknown pairs in these rows.
A candidate proves neither a particular end sequence nor ownership.

Validate schedule, successes, positions, lag tails, per-lane dense
sequences, serial intervals, counts and one probe per nonempty poll.
Use the first position to classify each grant by scheduled slot
(H1, U, H2, 1,024 each). Empty calls have no such label. Count them
even when the final canceled poll lacks a client return (14 and 3).
Keep all early sends (#41 trial 4, 329 and #43 trials 2/7, 119/58)
and two early fired timers in #43 trial 2. Maximum absolute scheduled
wall versus monotonic write discrepancy in these arms was 1.950 and
0.330 ms. The margin is a sensitivity check, no bound on clock error.
Names share writes. Trials failed repeatability and clock qualification.

| Log | Pulls | Empty | Nonempty | H1 with spare / grants | U | H2 |
|---|---:|---:|---:|---:|---:|---:|
| #41 |39069|6841|32228|3 / 8019|12772 / 16371|8 / 7838|
| #43 |19725|3172|16553|2 / 4286|6463 / 8186|224 / 4081|

Full counts nonempty anchors with enough hints to fill the width.
Extras sums capped additional lanes **before** removing overlap.
Ordered is the maximum eliminated Pull count preserving observed
grants exactly. Count adds 32 total, Bytes adds the conservative value
charge. Strict adds both time checks. Margin and Short each modify
Strict independently. Last column divides Strict by Pulls plus ACKs.

| Log | Width | Full | Extras | Ordered | Count | Bytes | Strict | Margin | Short | Pull % | RPC % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| #41 |1|32228|0|0|0|0|0|0|0|0|0|
| #41 |2|12783|12783|6697|6697|6697|6615|6126|6615|16.93|9.28|
| #41 |4|5343|27297|8239|8237|8237|7988|7219|7988|20.45|11.20|
| #43 |1|16553|0|0|0|0|0|0|0|0|0|
| #43 |2|6689|6689|3501|3501|3501|3441|3186|3441|17.44|9.49|
| #43 |4|2858|14346|4145|4145|4145|4005|3541|4005|20.30|11.04|

For each anchor the online rule can only try its first width minus
one hints in order. For scoring, require the *next* actual calls to
match that prefix without skipping. Never chain another call's hints.
For each valid group of k calls maximize k−1 plus the optimum after
the group, including k=1, breaking ties toward larger k. This oracle
uses hindsight to partition, never to add candidates. Phase counts
describe that partition. The last observed ACK includes intervening
serial Pulls. An extra lane's latest observed commit return preceding
issue screens out potential later arrivals, but read version, exact
snapshot tails, extra prefix contents, actual encoded sizes, retries
under wider conflicts and new grant times are unknown. The 64 KiB
stored record limit comes from [_dense/gateway.go](_dense/gateway.go).
Removing the byte charge while retaining time checks yields identical
strict counts. Wire envelopes, tickets and FDB history reads cost extra.
These ceilings apply only to this fixed sequence and model. A live
loop changes subsequent visibility, grouping, empties and pauses.

Strict absorbed H1/U/H2 counts were 0/6615/0 and 0/7987/1 in #41
(two then four), 2/3333/106 and 2/3884/119 in #43. The latter rotates
U by stride 17 and inserts four cold slots per H2 second among hot
shard 47 writes. Absorbed grants contained 96 and 107 of 256 cold
deliveries. This sparse burst case has continuing hot traffic. There
is no idle workload estimate or basis for reducing 30 ms empty waits.

### Earlier Pulls during long waits

Follow [rotation](ROTATION.md) for slowest 1% U ACK lag per trial/name
(µs, descending ID ties, round up). Here count only complete nonempty
Pull intervals inside observed commit return to delivering Pull entry.
Sum each interval once across overlapping waits per name/trial. Reached
counts tail events touching at least one such absorbed call.

| Log | Prior Pull s | Absorbed s two / four | Reached two / four | All nonempty Pull s | Project s | ACK s |
|---|---:|---:|---:|---:|---:|---:|
| #41 |8.330|3.609 / 4.818|176 / 176 of 176|90.418|15.954|54.841|
| #43 |1.475|0.687 / 0.916|85 / 85 of 88|49.034|8.109|30.990|

Summed client durations across consumers are exposure only. Extra
prefix reads, encoding and grant writes move into the anchor. Each
of the 32,228 and 16,553 grants still needs application work including
SQL and its own ACK with prefix validation. No inferred lag reduction,
throughput gain or CPU saving.

## Private prototype boundary

- [Public Pull](../../proto/urdr/v1/cluster.proto) returns one grant ID
  and one record list. [PostgreSQL](../../cluster/delivery.go) uses a
  Directory lease with database time. Use a separate experimental RPC
  returning ordered (opaque ticket, records) entries for one authorized
  subscriber and source in one cell. Keep individual ACKs. Never flatten
  ranges or let one ID advance multiple lanes.
- In one FDB attempt use the existing full scan and primary selection.
  Inspect ready suffix pairs in cyclic order until one spare. Stop on
  uncertainty or insufficient budget. Use ordinary conflict reads of
  registration and each selected lane, check epoch, generation overflow,
  checkpoint, pause, retry and expiry again. Use monotone snapshot tails
  only to bound exact ordinary log and history reads at that version.
  Require consecutive sequences, valid identities and equal copies as
  in [delivery.go](_dense/delivery.go). Fail on corruption. Enforce
  aggregate count, actual bytes including separate wire and transaction
  budgets, time and in-flight limits before issuing tickets. Preserve
  bounded singleton service if the primary alone exceeds the bundle cap.
- Install separate incremented generations, nonces, ranges and expiries
  atomically after validation. Rebuild on retry and expose only after
  commit. One rival takeover or ACK can now invalidate both selections.
  Bound retries and fall back to singleton on contention in a fresh
  attempt. Slow prefix reads can delay both. A lost response can strand
  both until expiry. Never infer failure from timeout.
- Process serially with independent per-lane failure handling. A slow
  first handler can exhaust the second lease. Check remaining slack,
  bound handler time where possible and leave expired work unacked.
  Use the dense 10 s lease, ACK strictly before expiry minus 250 ms
  and takeover at expiry plus 250 ms or later on each attempt. This
  cannot guarantee commit time. Require exact active ticket, source,
  name, generation, checkpoint and range for each ACK. The epoch and
  registration fences in [the design](../../docs/FDB_DESIGN.md) go
  beyond today's dense experiment. Reject stale and partial ACKs.
- Commit receipts keyed by projection and original position together
  with effects in application SQL. A stop after SQL before ACK causes
  redelivery from that checkpoint. Deduplicate and ACK the valid retry.
  Check durable progress on ambiguous ACK. A sibling success stands
  even if another fails. No cross-system atomicity or global ordering.
- Advance the cursor by compare-and-swap through the last granted lane
  after commit only. Never skip over unresolved suffix pairs to fill.
  Reserve cold turns, retain full scans and reduce width on SQL pressure.
  Capacity remains bounded by shared FDB and SQL resources. Adding
  consumers increases conflicts, cannot split a hot lane or move data.
  A failed cell stalls its own delivery. Keep migration and fencing
  separate from batching.
- Before performance trials test competing generations, expiry edges,
  partial ACK, lost replies, corruption, cancellation, SQL-stop replay,
  slow siblings and cold progress. Compare width two with singleton
  under matched repeated hot, uniform, sparse and idle loads. Measure
  effective grants per Pull, empty calls, bytes, conflicts, CPU, SQL,
  write and ACK tails and durable reconciliation. Retain the WAKE cost,
  clock, repeatability and adoption gates. No runtime change here.
