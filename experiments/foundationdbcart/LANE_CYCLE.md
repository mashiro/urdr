# Opposite moves and whole grants

## Hypothesis and rejection criteria before testing

At ce7225a, test whether two independent single-hop moves can stall
the [whole-grant projection](PREDECESSOR.md) with both sources online.
Use two distinct buckets and one shard per cell. Bind separate immutable
generation 7 and 8 Gateways to each guarded layout. A single fixed pair
cannot satisfy both next-generation checks. Require empty target buckets,
no second hop and no imported enqueue. Write a1 on A and z1 on B, move
a to B and write a2, then move z to A and write z2. Pull only afterwards.
Expect A=[a1,z2], B=[z1,a2]. Each last record needs the other grant's
first effect. No circular event chronology is required.

Reject this witness if any move or write is illegal, either log differs,
or fair repeated full pulls after lease takeover can advance either
projection or checkpoint under rollback. If reproduced, try persisting
the valid prefix with receipts on a version gap, retaining the original
whole Ack. Reject skipped versions, duplicate or conflicting effects,
partial or expired Ack, false waits, subscriber leakage or failure to
drain on restart with intact sources. Keep source loss as a separate
control. No change to the default consumer or Gateway.

## Offline reproduction

Run from experiments/foundationdbcart with the pinned Go toolchain and
modules already cached. The script disables downloads and skips native FDB.

```sh
bash owner-test.sh -race -vet=all -timeout=30s
python3 -IB -m unittest discover -s owner_model
```

Both ownerfake builds passed, including the readcontract overlay. All
ten model tests passed. [TestOwnerLaneCycle](_dense/lane_cycle_fake_test.go)
uses two independent transaction doubles with snapshot hints, actual
CommitDecision, Pull, Ack and Passed, and a temporary projection file.
Before enabling prefix persistence the restart assertion found an empty
file state after the first blocked A grant.

## Why retries alone fail

The [guarded layout](OWNER_GUARD.md) binds source and width. Generation
is pinned per endpoint. A7 and A8 share A's database, counters and lanes,
and likewise for B. The two moves run serially through retirement,
verification, installation and activation. Each uses a different bucket
with no origin at its old owner. Neither imported stream moves again.
This extends the [single-move test](ACTIVATION.md) to two moves allowed
by the fixture. A policy requiring globally unused destination cells or
draining all old subscribers before moving would exclude this schedule.

| Commit | Endpoint | Local sequence | Missing dependency on first delivery |
| --- | --- | --- | --- |
| a1 | A7 | 1 | none |
| z1 | B7 | 1 | none |
| a2 after moving a | B8 | 2 | a1 from A |
| z2 after moving z | A8 | 2 | z1 from B |

Both consumers start after all four commits. Three rounds with local
lease expiry and takeover returned the same two complete batches.
Both Passed queries per lane stayed false. Each attempt discards its
first effect, so neither receipts nor checkpoints change. With fixed
logs and grant boundaries this repeats by induction. Four records are
minimal here because each direction needs a distinct predecessor and
successor. With a single cross-source dependency the predecessor lane
can finish independently.

The [model](owner_model/test_lane_cycle.py) interleaves two ordered
append, move, append triples in 20 ways. Each move is indivisible here.
Only three pairs of lane orders occur. Putting both successors first
would contradict commit order. In both polling orders all 20 schedules
stall with two-record rollback and drain with durable prefixes. A
hypothetical one-record grant also drains under rollback. This control
changes grant boundaries only in the model and never shortens an Ack.

## Recovery and limits

The opt-in [consumer](_dense/projection_fake_test.go) saves new effects
and exact receipts together up to the first forward gap and returns
the gap. The application must permit visibility of that prefix. A
subscriber requiring all-or-nothing batch visibility cannot use this
workaround. Never acknowledge a blocked grant.

1. Save a1, reopen the file and reject a shortened Ack. B now commits
   z1 and a2 and acknowledges both. A still fails both waits.
2. Reject A's expired grant, wait through skew and pull again. Reject
   a changed duplicate. Skip exact a1, save z2 and restart before Ack.
   Reapply the full grant and acknowledge it. Only then do A's waits
   pass. Both streams have exactly two effects in version order.
3. Disable A delivery for a fresh subscriber. B saves only z1 across
   retries. Restore A with its keys, finish A and retry B. Both names
   end with identical independent receipts and effects. Permanent loss
   of A cannot be repaired by B's imported history.

For finite intact logs, the earliest unapplied commit in a serialization
consistent with lane and stream order has no missing predecessor. Its
lane can reach it after earlier fully applied grants are acknowledged.
This progress argument assumes fair retries, eventual valid leases,
trusted complete records, durable serialized projection writes and no
other dependencies. There is no cross-cell clock comparison. The file
remains a single failure point and serialization bottleneck. A hot lane
can still delay neighbors and adding cells does not clear old waits.
No native durability, throughput or failure isolation claim follows.
Keep the [native acceptance gates](PREDECESSOR.md#native-acceptance-before-publication)
and repeat these opposite moves with replicated application storage
and independent worker failures before considering live routing.

For whole-grant rollback with variable retry boundaries, see the
[one-record takeover experiment](GRANT_RETRY.md).
