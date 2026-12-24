# Quint models

Run `mise run test:proofs` for all models. Both `mise run check` and CI
use this task. To run specific models, use their paths relative to this
directory without the extension.

    mise run test:proofs protocol/Tokens design/Tokens induction/Prefix

Quint is the source for every check. The task installs the locked Quint
CLI in a temporary directory with npm. mise supplies Java, Apalache
(including TLC) and the Quint evaluator. The task shares one Apalache
server on the loopback interface across checks. The first run needs
network access to install the tools. No database is needed.

## Current protocols

Each model covers a protocol whose steps interleave between processes.
The table names the Go code that takes each step, by package directory
(`urdr` is the root), and the tests that run the real code. The task fails
when one of those functions no longer exists there.
Change the model in the same change as the protocol.

| Model | Protocol | Go code | Tests |
| --- | --- | --- | --- |
| [Decisions](protocol/Decisions.qnt) | Two clients decide on one stream, conflict, retry and recover a lost reply. | `urdr.executeRemote`, `store/postgres.CommitAtomic`, `store/postgres.LookupDecision`, `store/foundationdb.CommitAtomic`, `store/foundationdb.LookupDecision` | `FuzzCommands`, `TestConcurrentReplay` |
| [Grants](protocol/Grants.qnt) | Workers lease, handle and acknowledge a shard across an expired lease, a partial acknowledgement, a pause, a contract mismatch and a new handler version. | `internal/cellstate.Registration`, `urdr.deliverCell`, `store/postgres.PullDelivery`, `store/postgres.Ack`, `store/postgres.PauseSubscriber`, `store/postgres.SetHandlerVersion`, `store/foundationdb.PullDelivery`, `store/foundationdb.Ack`, `store/foundationdb.PauseSubscriber`, `store/foundationdb.SetHandlerVersion` | `FuzzDelivery`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Halts](protocol/Halts.qnt) | An audit halts a damaged lane while an operator clears it and workers of other contracts ask for grants or register. The contract can get lost. | `store/foundationdb.auditLanes`, `store/foundationdb.subscriber`, `store/foundationdb.recordStart`, `store/foundationdb.StartSubscriber`, `store/foundationdb.PullDelivery`, `internal/cellstate.registered`, `internal/cellstate.Register` | `TestHaltedLaneKeepsItsGroup`, `TestClearedLaneWaitsForItsGroup`, `TestClearedReactorWaitsForItsRegistration`, `TestStartRecordOutlivesTheLanes`, `TestAuditLeavesARepairedLane` |
| [Parking](protocol/Parking.qnt) | A failed event parks its stream. The shard goes on without it while retries bring the stream up to the checkpoint. | `urdr.deliverCell`, `internal/cellstate.Changes`, `store/postgres.pullParked`, `store/postgres.settleGrant`, `store/foundationdb.reserveParked`, `store/foundationdb.settle` | `TestRandomParkingWithCrashes`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Tokens](protocol/Tokens.qnt) | A subscriber starts from another one or from the end of the log, also again after an operator cleared its lane, and a wait asks whether it handled everything that a command wrote. | `internal/cellstate.PassedStatus`, `internal/cellstate.Copy`, `store/postgres.Passed`, `store/postgres.StartSubscriber`, `store/foundationdb.Passed`, `store/foundationdb.StartSubscriber`, `store/foundationdb.forgetDelivery` | `TestMemoryCell`, `FuzzPostgresCell`, `FuzzFoundationDBCell`, `TestClearedLaneForgetsItsFormerRange`, `TestClearedLaneRetriesFailures` |
| [Checkpoint](protocol/Checkpoint.qnt) | A client of the event service saves its cursor after it handled an event, and restarts. | `subscriber.follow` | `TestASubscriberHandlesEachEventAndKeepsItsPlace`, `TestASubscriberNamingAShardTwiceReceivesItsEventsOnce` |
| [Cells](protocol/Cells.qnt) | Two FoundationDB databases bind their sources. Workers copy events to SQL before they acknowledge them. | `store/foundationdb.copyAndAdvance`, `store/foundationdb/internal/history.Save` | `TestCells`, `TestRecovery`, `TestSourceScope` |
| [Stamps](protocol/Stamps.qnt) | FoundationDB transactions commit decisions in groups, and a reader resumes between events of one transaction. | `store/foundationdb.commitPacket`, `store/foundationdb.commitStampedGroup`, `store/foundationdb.stampedPage` | `TestPacket`, `TestBlockPositions`, `TestPacketWidth`, `TestRecovery` |
| [Domain](protocol/Domain.qnt) | Streams of two types share an ID and a command ID in one domain. | `store.Shard`, `store/foundationdb.streamKey` | `TestDomain`, `TestTypedPacket`, `TestDecisionIndexNeedsEveryDecision` |

[cases](cases) lists the protocol configurations. A number is the expected
count of distinct reachable states. TLC must finish the search with no
violation of `safety`. The other rows name the individual invariant that
the injected fault must break. A type error, timeout or unrelated failure
does not count as a counterexample.

Each module declares `pure val fault = "normal"`. For a fault case the
runner changes only that constant in a temporary copy. Compare `fault`
directly with a string using `==` or `!=` so the runner can check that
[cases](cases) includes every fault. The second healthy configuration
of Stamps sets `single` to true.

For example, [protocol/Tokens](protocol/Tokens.qnt) checks the command's
whole range when a subscriber inherits parked work. The `leftover` and
`uncounted` cases leave stale data behind when an operator clears a
lane. Both let a wait succeed before the copy handles the whole command.
[protocol/Halts](protocol/Halts.qnt) checks ownership during audit, lane
repair and loss of a registration. The models use small bounds and assume
atomic store operations. The Go tests exercise the adapters.

## Design checks

The third edition of the design also explores features that have yet to
ship, including tracked Views, contract changes and restore with a new
epoch. See [the specification](../docs/SPEC.md) for the current framework
contract. Each model states its own assumptions. A proof about a model
does not prove that the Go code, database or external service implements it.

| Directory | What the checker establishes |
| --- | --- |
| [induction](induction) | Apalache checks that `init` establishes `inductive`, that `step` preserves it, and that it implies `safety`. These arguments have no step bound. Each `stepFault…` must produce a safety counterexample within six steps. |
| [design](design) | TLC explores all reachable states for the fixed bounds in each module. It also refutes `noWitness` to show that a specified normal path is possible, and checks each `initFault…` against `safety`. |

[design-cases](design-cases) gives each module's name, expected state count
or `induction`, number of fixed tests and number of faults. Review changes to
these counts alongside the model. The task checks the inventory, typechecks
each original module and runs its fixed tests with `quint test`.

- [Decision](induction/Decision.qnt) covers a race to commit one command.
  [Command](design/Command.qnt), [Retry](design/Retry.qnt) and
  [Unique](design/Unique.qnt) exercise concrete histories.
- [Prefix](induction/Prefix.qnt) tracks contiguous progress for one stream.
  [design/Tokens](design/Tokens.qnt) checks which events a published
  View covers, including filters and changes to event types.
- [Fence](induction/Fence.qnt), [Exposure](induction/Exposure.qnt),
  [Deadline](induction/Deadline.qnt) and [TimerOrder](induction/TimerOrder.qnt)
  cover stale workers, prior deliveries, late requests and timer ordering.
- [OneSlot](design/OneSlot.qnt) also checks eventual acknowledgement
  given recovery and fair scheduling. Each `initStuck…` must produce a
  cycle violating that property. Other models make no progress claim.

Quint 0.35 cannot translate multiple initializers sharing an action to
TLC (QNT409). For each finite design check, [check.mjs](check.mjs) keeps
the selected initializer and omits other initializers and fixed runs in a
temporary copy. Keep each initializer on one line with two leading spaces
and indent continuations of `run` by four spaces. Keep the transition and
invariant definitions common to every case.

## Search for more failures

`go test` runs the fuzz tests on fixed seeds. To try others:

    go test -run '^$' -fuzz FuzzCommands -fuzztime 1m .
    go test -run '^$' -fuzz FuzzDelivery -fuzztime 1m .
    scripts/with-test-db postgres -- go test -run '^$' -fuzz FuzzPostgresCell -fuzztime 1m .
