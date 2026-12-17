# Ordered projection across one offline move

## Design and rejection criteria before implementation

Start at 9a0dcef (#57). Hold a real dense Pull grant on A before
[activation](ACTIVATION.md). Deliver B first. Demonstrate that even
valid whole grants and distinct positions permit version 4 before 1.
Keep the retired source serving its own lanes. Use the two owner doubles
with opt-in snapshot probes and a third, application-owned local file.
Serialize one writer and atomically replace its entire snapshot per
grant. Key receipts by subscriber and original scoped position, compare
the entire record on retry, and append effects only at the next version
of that subscriber and stream. Roll back the whole batch on a gap.
Only then attempt the original whole Ack. Never compare cell clocks.

Reject any reordered, missing after recovery, repeated or conflicting
effect, partial batch, imported enqueue, invalid grant advancing progress,
or successful old wait via B, another subscriber or effects alone.
Require repeatable blocking of unrelated work behind the same gap,
independent progress elsewhere and recovery after restoring A.

## Reproduce offline

From experiments/foundationdbcart with the pinned toolchain and modules
already cached, run

```sh
python3 -IB -m unittest discover -s owner_model
bash owner-test.sh -race -vet=all -timeout=30s
```

The Python model illustrates a single stream using receipt count. The
[Go schedules](_dense/predecessor_fake_test.go) call the experiment's
actual CommitDecision, Pull, Ack and Passed methods and the test-only
mover in both ownerfake builds. Snapshot hints read the same map without
registering conflicts, enabled only in this fixture. FDB, transport and
worker processes are simulated. The [projection](_dense/projection_fake_test.go)
is a test consumer with a real temporary file. There is no production
integration, SQL execution, native cluster or availability measurement.

## Schedule and findings

1. A emits z1–3 and a1–3 in one shard. Subscriber other commits and
   acknowledges all six. Hold view's grant across retirement, sealed
   copy, install and activation. B starts empty. Append a4 at B:0:1.
   With arrival order alone both grants pass Ack and a sees **4,1,2,3**.
2. With the barrier, replay the original command on B to obtain A's
   token at sequence 6. Append a neighbor behind a4. Substitute an
   unavailable transaction boundary on A. Pull and Passed fail there.
   Other finishes B using its own retained effects. View rejects all
   three B attempts, including the neighbor. Let each lease elapse
   locally. No partial checkpoint or effect survives. A separate
   truncated response and a late version gap test prefix rollback.
3. Restore A with its original keys and grant. Commit view's A effects
   and discard the worker before Ack. Reopen the file. B can now commit
   and acknowledge both events because version 3 is durable. A's wait
   still returns false and B rejects the old token. A successful wait
   proves only that subscriber's checkpoint at the named source. It
   relies on consumers following the commit-before-Ack rule.
4. Expire A's grant, observe the takeover delay, then pull again. Reject
   expired, superseded, wrong-name, wrong-source and shortened tickets.
   A changed duplicate fails before Ack. Exact redelivery compares the
   full record even after a4, skips prior effects and acknowledges the
   new grant. Only then does A pass. Each subscriber has eight receipts
   and a's effects in version order. A and B use independent clocks.
   Each source still uses its existing lease skew rules.

## Limits and recovery

Assume trusted Pull responses, one stream type, complete unfiltered
history from version one, stable subscriber names and unique source
incarnations. The fixture inspects the experiment's private grant format
to check batch completeness. Only the issuing Gateway authorizes Ack.
A stale worker may commit a valid effect even if its subsequent Ack fails.
Use a single writer object per file and reopen only after stopping it.
File sync, rename and directory sync model a local commit. Losing this
file after checkpoints advance requires a coordinated rebuild. Whole-file
rewrites, unbounded receipts and one mutex make this a bottleneck and a
failure point. Use a replicated transactional application store with
unique receipts and locked or conditional stream versions for real
replicas. Arbitrary downstream calls need separate idempotency.

Keep A's sealed log, grants, checkpoints and delivery workers available.
Retry after predecessor commit and lease takeover. Never skip a gap or
substitute B's history for A delivery. Permanent source loss, a missing
event, poison record or stopped old consumer can stall the entire lane
indefinitely. [Opposite moves](LANE_CYCLE.md) reproduce a circular wait
even with both sources online when a gap rolls back earlier effects.
More cells can move
buckets but cannot split a hot stream, clear earlier dependencies or
remove shared ingress and projection failures.

## Native acceptance before publication

Keep the [activation gates](ACTIVATION.md) closed. Repeat on independent
durable clusters with redundant Gateways, real workers and replicated
application storage. Predeclare outage, catch-up, blocked-lane age,
unaffected-lane latency and error budgets. Race stale and replacement
workers, skew clocks within each source's budget, lose commit and Ack
replies and kill processes on both sides of each commit. Partition and
restore each source and the application store separately, including host
and zone failures. Verify independent lanes against a no-move control.
Audit an independent command ledger against every source log, grant,
checkpoint, wait, receipt and ordered effect. Require zero imported
enqueues, gaps after recovery, overtakes, duplicate effects, stale advances
or false waits. Measure hot-shard contention and prove bounded recovery
within budget before routing traffic. Refuse moves with unresolved
dependency cycles or unsupported history.
