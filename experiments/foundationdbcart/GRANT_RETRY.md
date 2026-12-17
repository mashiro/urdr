# One record on lease takeover

## Contract and rejection criteria before implementation

At 207159e the [API](../../docs/API.md) allows new batch
boundaries from the first pending event. The [spec](../../docs/SPEC.md)
requires whole acknowledgement. The [server](../../docs/CLUSTER_SERVER.md)
records one range per grant. [PostgreSQL](../../cluster/delivery.go)
selects up to 128 rows from the acknowledged offset and replaces last_seq
on expiry. The [wire](../../proto/urdr/v1/cluster.proto) has no client
range selector or partial Ack. [Dense](DENSE.md#delivery) also starts
at the checkpoint. Its [writer](_dense/batch.go) commits all events of
a decision together, but [Pull](_dense/delivery.go) cuts at 32 records
even inside a decision. Test that distinction with a 33-event decision.

Opt in only on test Gateways. After availability and the conflict-tracked
lane read, choose checkpoint + 1 for a replacement of an outstanding
expired grant. Use ordinary pages again after Ack. Keep the existing
[rollback consumer](PREDECESSOR.md) and [cycle control](LANE_CYCLE.md).
Expect both blocked lanes to drain without prefix persistence. Reject
early replacement, altered live ranges, reused generation or nonce,
stale or partial advances, false waits, leaked subscriptions, reordered,
changed or duplicate effects, or failure to recover after restart and
source restoration. Check overlapping old workers and lost Ack.

Reject this policy for anyone requiring immutable retry ranges, original
batch visibility or indivisible multi-event effects. A successful new
grant can expose just the old first event. Even a late old transaction
may find some effects already visible. Model singleton delivery from
the outset separately for fixed boundaries, and whole decisions where
required. No public API, default policy or production rollout change.

## Offline reproduction and observations

In experiments/foundationdbcart with the local toolchain and cached
modules, run

```sh
python3 -IB -m unittest discover -s owner_model
bash owner-test.sh -race -vet=all -timeout=30s
```

The [tests](_dense/grant_retry_fake_test.go) set singleOnExpiry on both
delivery Gateways. There is no CLI switch. Both new Go tests initially
received the old full width on takeover. The default control still
rolls back three rounds. In the opt-in run, A=[a1,z2] and B=[z1,a2]
both roll back before expiry. Each replacement starts at sequence one,
increments the lane generation and gets a fresh nonce and lease. The
first successful A Ack passes a1 alone. Both tails then drain.
An edited old ticket, a stale generation or a stale nonce cannot advance
the lane. Layout generations 7 and 8 are independent of grant generations.

A delayed B worker can commit both records after takeover. Its Ack fails.
A delayed A worker can then skip a1 and add z2 atomically. After reopening
the projection, changed data fails even with the right position. Exact
duplicates let each current worker Ack only its own range. Lost Ack
requests leave waits pending. After an Ack commits, replaying that Ack
fails and Passed resolves uncertainty. For 33 events the first 32 effects
survive a missing Ack. Replacement covers one, then a normal page covers
2 through 33. Only the latter Ack passes the decision token.

Each projection transaction publishes all *new* effects and receipts for
its grant together. The old two-record range can already be partly visible
through a different grant. For immutable units, start with singletons or
one complete decision per grant. The [model](owner_model/test_lane_cycle.py)
checks two events per decision with aligned pairs from the start. A real
decision policy would need reliable boundaries and size limits. If the
original two opposing batches must remain indivisible, neither has a
legal first commit under independent rollback. Prevent that layout or
coordinate application publication across both lanes.

## Cost and progress

Ack closes at issuance + 9.75 s. Replacement opens at +10.25 s on the
issuing source's clock. Polling sooner cannot rescue a blocked grant.
In the symmetric schedule both timers can overlap. With immediate fair
polls at takeover the first effects can progress then, and a successful
Ack needs no further expiry before the next Pull. A new blocked grant
starts another timer. These are eligibility times, with no wall-time
bound on transactions, polling, failures or scheduling.

The model polls each unfinished lane once per round after any outstanding
leases become replaceable. Counts exclude empty polls, Passed and fault
injection. Across 20 move interleavings and both poll orders, all 40
fixed full-range controls stall. All 40 replacement runs finish with
four Acks. There are 36 runs with six nonempty Pulls, two with seven and
two with eight. A successor at a lane head may block before its predecessor
and delay the opposite tail. Starting with singletons uses two fewer
Pulls in each run and the same four Acks. Compared with two successful
full grants on an unblocked layout, the symmetric recovery uses four
extra Pulls and two extra Acks. Even an unrelated expiry can add one
Pull and one Ack to redeliver an otherwise ready page.

For finite logs consistent with a common commit order, consider the
earliest unacknowledged record. All its predecessors have durable effects
or it is itself an exact duplicate. Even if its page rolls back, a
singleton retry can advance it. This needs fair service, eventual timely
completion, all issuers using the policy, trusted intact logs and the
[projection assumptions](PREDECESSOR.md#limits-and-recovery). A stopped
A leaves B able to publish z1 but unable to apply a2 until A returns
with its original keys. Missing history, poison records and permanent
source loss can block indefinitely. Additional cells cannot bypass that
dependency or split a hot lane. Keep retired delivery available through
catch-up. The single projection file remains a bottleneck and failure
point. The doubles establish neither availability nor performance.

## Native acceptance

Keep the [native gates](PREDECESSOR.md#native-acceptance-before-publication).
On independent replicated cells and replicated application storage, race
multiple issuers and old workers around both skew boundaries, restart
after lost commit and Ack replies, and restore each isolated source.
Include multi-event decisions, hot lanes, mixed issuer versions and
unaffected controls. Audit original positions, complete receipt bytes,
versions, grant generations, nonces, checkpoints and waits against an
independent ledger. Require zero stale advances, duplicate effects,
false waits or missing events after recovery. Set budgets beforehand
for extra transactions, blocked age, catch-up, unaffected p95 and errors.
Reject rollout if budgets fail or consumers require stronger visibility.

For prevention with fixed retry ranges, see the
[initial grant boundary experiment](MOVE_BOUNDARY.md).
