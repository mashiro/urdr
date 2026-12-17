# Start a grant at every incoming stream dependency

## Design and rejection criteria before testing

At 1ad0029 keep the [whole-grant consumer](PREDECESSOR.md) in rollback
mode. On first issue only, stop before the first interior record whose
immediate predecessor belongs to another cell. Test using the predecessor
in local installed history, which preserves its source position. Delivery
can run on a different layout generation from activation. On takeover
reuse the stored range, even after append or a policy switch. Keep the
[API](../../docs/API.md) and default selection unchanged.

Build edges between grants for lane order and stream versions. Search
legal interleavings of distinct single-hop moves, including a predecessor
whose own batch waits on an incoming stream and rings of three cells.
Reject prevention if a legal cycle or fair permanent stall remains.
Check apparent cycles against append-before-freeze and activate-before-write
order. Compare nonempty pulls, Acks and surplus cuts with the
[40 controls](GRANT_RETRY.md). If viable, exercise real Gateway methods
with the offline doubles. Reject changed retry contents, partial effects
or Ack, stale advances, subscriber leakage, false waits or failure to
recover after restart. Distinguish the record cap from a decision boundary.

## Why the cut works under these assumptions

Use one vertex per whole grant for one subscriber. Add an edge from
each lane grant to the next and from each predecessor grant to the
grant containing its stream successor, omitting self edges. Assume a
finite intact history with a serialization respecting lane and stream
order. Dense writes [allocate consecutive records](_dense/batch.go).
Within a decision use record order to break ties. A [move](ACTIVATION.md)
retires the source before installation and destination writes. No
imported enqueue, second hop or change of shard within a source is allowed.

Rank a grant by its **first** record in that serialization. Lane edges
increase rank. For a cross-cell edge P to Q, the predecessor may be
anywhere in P, but its successor must start Q. Thus first(P) is at or
before the predecessor, strictly before first(Q). Even if P itself waits
on another move, every edge increases rank. This also covers extra cuts
from early polls and page limits. No shared clock or global rank service
is needed. With whole rollback, serialized durable receipts and effects,
no additional application dependencies, fair polling and eventual timely
completion, a minimum pending grant can advance. Repeat for the remainder.
Missing data, permanent outages or additional application dependencies
can invalidate progress.

The [model](owner_model/test_move_boundary.py) interleaves three ordered
append, move, append triples in a ring of distinct buckets. All 1,680
schedules produce one of seven lane layouts. Full grants cycle in all
seven, and the proposed grants in none. The eighth puts every successor
before the next outgoing predecessor. Following the ring would place
the first append before itself, even with singleton grants. A legal
extreme is A=[a1,c2], B=[a2,b1], C=[b2,c1]. Split A only. B can hold
back b1 while waiting on A, and C can hold back c1 while waiting on B.
The [Go chain](_dense/move_boundary_fake_test.go) adds a3 in the same
decision as a2. Poll C and B early, Ack a1, wait for both leases, then
Ack B, C and A's tail. Prevention removes the cycle, **not all waits**.

## Implementation and cost

Only the offline tests enable moveBoundary. The [issuer](_dense/delivery.go)
checks a normal candidate page against history as usual. For the first
occurrence of each stream inside the page after the leading stream,
skip version one and read the preceding version's history key locally
with conflicts. A foreign scoped position marks a cut. No remote read,
new key or wire field is needed. Version alone cannot distinguish an
import from a local continuation. The immutable copied history works
even on the generation 7 delivery endpoint after generation 8 activation.
Assume trusted copies and unique source identities. Missing or malformed
predecessor records detected during lookup fail the pull. A verified
per-stream cut or writer marker could avoid fetching predecessor payloads.

This adds up to 31 sequential point reads per new page. Candidate records
beyond a cut are read and checked again on later pulls. Many adjacent
incoming streams can force singletons and repeated reads of up to 32
records per issue. Already applied predecessors still trigger cuts.
Avoiding those may require subscriber-specific progress or receipts.
Choosing a minimum set of cuts in general requires knowledge of other
lanes' dependencies and boundaries or an equivalent scheduling invariant.

For the same 20 histories and two poll orders as [takeover](GRANT_RETRY.md),
poll each unfinished lane once per round after any necessary expiry.
Exclude empty polls, Passed and injected faults. The fixed control
stalls in all 40 cases (240 nonempty pulls and zero Acks at three rounds).

| Policy | Nonempty Pull | Ack | Total |
| --- | ---: | ---: | ---: |
| Singleton on expiry | 246 | 160 | 406 |
| Singleton from start | 166 | 160 | 326 |
| Cut before incoming predecessor-dependent records | 158 | 156 | 314 |

36 symmetric runs use four Pulls and four Acks without waiting. Four
asymmetric runs need three Acks. Two need three Pulls and two need four
because a successor is polled first. Trying both single cuts proves
three grants suffice for each layout. The symmetric runs each make
one surplus cut. With asymmetric logs the cut must separate the old
record from the incoming successor on the old-first lane. These counts
measure calls only.

## Offline reproduction and recovery

From experiments/foundationdbcart with the pinned toolchain and cached
modules, run

```sh
python3 -IB -m unittest discover -s owner_model
bash owner-test.sh -race -vet=all -timeout=30s
```

Before enabling cuts the model found cycles and both two-cell Go tests
received two records instead of one. All 14 model tests and both Go
builds including readcontract passed offline. The tests exercise actual
Pull, Ack and Passed with the existing transaction doubles. Restart the
Gateway over retained keys and reopen the projection after effect commit
without Ack. Append while the grant is outstanding. Ack closes at expiry
minus skew. At expiry plus skew reissue exactly the stored range with
fresh generation, nonce and lease. Reject partial, expired and stale
tickets. Deduplicate the entire retry and pass only through its Ack.
A second subscriber obtains different initial widths and identical final
receipts. A pre-existing unsplit grant remains unsplit and rolls back
on a gap. If both legacy grants already cycle, enabling cuts cannot
repair them. Start with clean lanes or drain old grants before moving.
All issuers must use this policy throughout, including after restart.

The first moved decision can contribute multiple events to one grant.
The existing 32-record limit still splits a 33-event decision. With
one leading record, 31 of those events fit and two remain. Only the
last Ack passes the decision token. Consumers requiring indivisible
decisions need decision metadata and size constraints.

## Native work before rollout

Follow the [activation gates](ACTIVATION.md#publication-blocked-pending-native-acceptance)
on independent replicated cells and replicated projection storage.
Race issuers, appends, lost replies and process restarts around both skew
limits. Include three-cell chains, many incoming streams, mixed versions,
retired-source failures and hot shards. Audit exact positions, effects,
receipts, original ranges and waits against an independent ledger.
Require zero stale advances, partial publication, gaps and duplicate
effects. Set budgets first for read bytes, conflicts, blocked age,
catch-up and unaffected p95 and errors. More cells cannot split a hot
lane or replace missing predecessors. Retain old delivery and progress.
The shared projection file remains a bottleneck and single failure point.
No native durability, throughput or availability was measured.

See [the offline boundary cost comparison](BOUNDARY_COST.md) for the
marker counterexample and measured encoded lengths.
