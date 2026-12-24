# Quint models

Run `mise install` at the repository root to install Quint and Node.js.
With mise active in your shell, run `quint --version` or
`quint typecheck proofs/protocol/Tokens.qnt` directly. Without shell
activation, use `mise exec -- quint --version`.

Run `mise run test:proofs` for all models. Both `mise run check` and CI
use this task. To run specific models, use paths relative to this
directory without the extension.

    mise run test:proofs protocol/Tokens design/Tokens induction/Prefix

The task uses the same Quint CLI. On the first run, mise installs Java,
Apalache (including TLC) and the Quint evaluator. The task shares one Apalache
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
| [Emission](protocol/Emission.qnt) | Writers of two releases store events while an operation closes a stream type, finds the end of the shards, rebuilds claims, waits for required processing and switches the rules. An audit stops the Cell, and a repeated command reads ahead. | `internal/emission.BeginEmissionChange`, `internal/emission.RebuildClaims`, `internal/emission.ActivateEmission`, `internal/emission.AbortEmission`, `internal/emission.CheckDecision`, `urdr.underContract`, `urdr.permitWork`, `urdr.Complete`, `store/postgres.SetVersion`, `store/postgres.verify`, `store/foundationdb.SetVersion`, `store/foundationdb.admit`, `store/foundationdb.halt`, `store/foundationdb.commitStampedGroup` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestHaltConflictsWithEveryChange`, `TestHintedPacketSeesTheCell`, `TestUpcasterVersion`, `TestClaimRulesChangeUnderWrites`, `TestChangeWaitsForRequiredProcessing` |
| [Lanes](protocol/Lanes.qnt) | A change of the contract waits for the progress of a subscriber on FoundationDB while the subscriber goes on, parks an event, or is halted, cleared and started again, while the parked stream is deleted, and while the control record changes. | `internal/emission.ActivateEmission`, `store/foundationdb.Handled`, `store/foundationdb.anyParked`, `store/foundationdb.Group`, `store/foundationdb.relyOn`, `store/foundationdb.setBack`, `store/foundationdb.writeLanes`, `store/foundationdb.indexDelivery`, `store/foundationdb.auditLanes`, `store/foundationdb.eachControl` | `TestChangeGoesOnBesideDelivery`, `TestChangeConflictsWithWhatItReliesOn`, `TestChangeWaitsForItsCut`, `TestChangeLooksForParkedStreams` |
| [Pages](protocol/Pages.qnt) | Two processes rebuild claims in pages that can end in the middle of a stream, while streams are deleted and answers get lost. | `urdr.claims`, `internal/emission.RebuildClaims`, `store/postgres.Claim`, `store/foundationdb.Claim` | `TestDeletingAStreamBetweenPagesOfClaims`, `TestClaimsForStoredEvents` |
| [Epochs](protocol/Epochs.qnt) | Two commands of one App read, decide and commit while the Cell is restored to a backup with other events at the same version. Answers get lost, and handlers write timers and steps. | `urdr.executeRemote`, `urdr.underContract`, `urdr.stillIn`, `urdr.readEmission`, `urdr.pull`, `urdr.stateIn`, `internal/emission.CheckEpoch`, `internal/emission.CheckState` | `TestRestoreDuringACommand`, `TestRestoreThatHasTheLostOutcome`, `TestRestoreWhileReading`, `TestRestoreBeforeAReplay`, `TestRestoreDropsTheWorkOfTheFormerEpoch` |
| [Grants](protocol/Grants.qnt) | Workers lease, handle and acknowledge a shard across an expired lease, a partial acknowledgement, a pause, a contract mismatch and a new handler version. | `internal/cellstate.Registration`, `urdr.deliverCell`, `store/postgres.PullDelivery`, `store/postgres.Ack`, `store/postgres.PauseSubscriber`, `store/postgres.SetHandlerVersion`, `store/foundationdb.PullDelivery`, `store/foundationdb.Ack`, `store/foundationdb.PauseSubscriber`, `store/foundationdb.SetHandlerVersion` | `FuzzDelivery`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Halts](protocol/Halts.qnt) | An audit halts a damaged lane while an operator clears it and workers of other contracts ask for grants or register. The contract can get lost, and a change of the emission contract tells whether it is. | `store/foundationdb.auditLanes`, `store/foundationdb.subscriber`, `store/foundationdb.recordStart`, `store/foundationdb.StartSubscriber`, `store/foundationdb.PullDelivery`, `internal/cellstate.registered`, `internal/cellstate.Register`, `internal/cellstate.Group`, `store/postgres.Group`, `store/foundationdb.Group` | `TestHaltedLaneKeepsItsGroup`, `TestClearedLaneWaitsForItsGroup`, `TestClearedReactorWaitsForItsRegistration`, `TestStartRecordOutlivesTheLanes`, `TestAuditLeavesARepairedLane`, `TestGroupNamesTheDamagedRecord`, `TestChangeMeetsTheFirstRegistration`, `TestChangeNamesTheDamagedRecord` |
| [Parking](protocol/Parking.qnt) | A failed event parks its stream. The shard goes on without it while retries bring the stream up to the checkpoint. | `urdr.deliverCell`, `internal/cellstate.Changes`, `store/postgres.pullParked`, `store/postgres.settleGrant`, `store/foundationdb.reserveParked`, `store/foundationdb.settle` | `TestRandomParkingWithCrashes`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Tokens](protocol/Tokens.qnt) | A subscriber starts from another one or from the end of the log, also again after an operator cleared its lane, and a wait asks whether it handled everything that a command wrote. | `internal/cellstate.PassedStatus`, `internal/cellstate.Copy`, `store/postgres.Passed`, `store/postgres.StartSubscriber`, `store/foundationdb.Passed`, `store/foundationdb.StartSubscriber`, `store/foundationdb.forgetDelivery` | `TestMemoryCell`, `FuzzPostgresCell`, `FuzzFoundationDBCell`, `TestClearedLaneForgetsItsFormerRange`, `TestClearedLaneRetriesFailures` |
| [Checkpoint](protocol/Checkpoint.qnt) | A client of the event service saves its cursor after it handled an event, and restarts. | `subscriber.follow` | `TestASubscriberHandlesEachEventAndKeepsItsPlace`, `TestASubscriberNamingAShardTwiceReceivesItsEventsOnce` |
| [Cells](protocol/Cells.qnt) | Two FoundationDB databases bind their sources. Workers copy events to SQL before they acknowledge them. | `store/foundationdb.copyAndAdvance`, `store/foundationdb/internal/history.Save` | `TestCells`, `TestRecovery`, `TestSourceScope` |
| [Stamps](protocol/Stamps.qnt) | FoundationDB transactions commit decisions in groups, and a reader resumes between events of one transaction. | `store/foundationdb.commitPacket`, `store/foundationdb.commitStampedGroup`, `store/foundationdb.stampedPage` | `TestPacket`, `TestBlockPositions`, `TestPacketWidth`, `TestRecovery` |
| [Domain](protocol/Domain.qnt) | Streams of two types share an ID and a command ID in one domain. | `store.Shard`, `store/foundationdb.streamKey` | `TestDomain`, `TestTypedPacket`, `TestDecisionIndexNeedsEveryDecision` |

[cases](cases) lists the protocol configurations. Each `normal` row gives
the expected number of distinct reachable states and all the invariants
that must hold. Write `val safety` on one line, joining these invariants
in order with `and`. TLC must finish the search with no violation of
`safety`. Each fault row names the individual invariant that the fault
must break. A type error, timeout or unrelated failure does not count as
a counterexample.

Each module declares `pure val fault = "normal"`. For a fault case the
runner changes only that constant in a temporary copy. Compare `fault`
directly with a string using `==` or `!=` so the runner can check that
[cases](cases) includes every fault. The second healthy configuration
of Stamps sets `single` to true and checks the same invariants.

For example, [protocol/Tokens](protocol/Tokens.qnt) checks the command's
whole range when a subscriber inherits parked work. The `leftover` and
`uncounted` cases leave stale data behind when an operator clears a
lane. Both let a wait succeed before the copy handles the whole command.
[protocol/Halts](protocol/Halts.qnt) checks ownership during audit, lane
repair and loss of a registration. It also checks that a change of the
emission contract reports a lost registration as damage, and one that commits
while it reads as neither lost nor damaged.
[protocol/Emission](protocol/Emission.qnt) checks that no writer crosses
the cut of a contract change and that nothing changes after an audit stop.
It rebuilds the claims in one step. [protocol/Pages](protocol/Pages.qnt)
shows that the pages have the same result when streams are deleted between
them. [protocol/Lanes](protocol/Lanes.qnt) checks that a change activates only if
the progress it relied on still holds at the commit, that deliveries which go
well never make it run again, and that a count of parked streams that are gone
never holds it back.
[protocol/Epochs](protocol/Epochs.qnt) checks that no state or work from
before a restore gets into the restored Cell, also when another command has
already noticed the restore. The models use small bounds and assume
atomic store operations. The Go tests exercise the adapters.

## Design checks

These models also explore planned features in the
[third-edition design proposal](../docs/design/README.md), including tracked
Views, contract changes and restore with a new epoch. The
[acceptance tests](../docs/design/EVIDENCE.md#reviews) describe which
behaviors to check against the implementation.
See [the specification](../docs/SPEC.md) for the current framework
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

| Question | Models and limits |
| --- | --- |
| Can a command commit twice? | [Decision](induction/Decision.qnt) assumes retained outcomes and atomic installation of both stream heads. [Command](design/Command.qnt), [Retry](design/Retry.qnt) and [Unique](design/Unique.qnt) cover concrete histories, including a lost reply and competing claims on one value. |
| What has a subscriber processed? | [Prefix](induction/Prefix.qnt) tracks one stream. [Delivery](design/Delivery.qnt) exercises three events with zero or one parking slot. [Tokens](design/Tokens.qnt) checks View coverage after filtering and conversion. [Checkout](design/Checkout.qnt) separates acknowledgement, application and external acceptance. |
| Who can still write? | [Fence](induction/Fence.qnt) assumes fresh terms. [Gate](design/Gate.qnt), [Handoff](design/Handoff.qnt) and [Rollback](design/Rollback.qnt) model a change of contract, a transfer of work and an incompatible rollback. Handler compatibility is an input. |
| Can a late write undo a skip? | [Reservation](design/Reservation.qnt) races two grants. [ViewSkip](design/ViewSkip.qnt) and [ActionSkip](design/ActionSkip.qnt) assume a surviving record of suppression across restore. |
| Can a delayed request take effect? | [Exposure](induction/Exposure.qnt) tracks earlier deliveries. [Deadline](induction/Deadline.qnt) requires the receiver to enforce the cutoff. [Remote](design/Remote.qnt) fixes the destination across retries. [Effects](design/Effects.qnt) assumes the receiver retains its decision. |
| Can an old timer fire? | [TimerOrder](induction/TimerOrder.qnt) orders declarations for one name. [Timers](design/Timers.qnt) models two owners and assumes old attempts are fenced after restore. |
| Can a View change while an Action depends on it? | [Dependency](design/Dependency.qnt) races two administrators. [Cutover](design/Cutover.qnt) covers two generations on one shard. A consistent cut across many shards needs separate testing. |
| Is it safe to reopen? | [Erase](design/Erase.qnt) drains one participating database. [Rebuild](design/Rebuild.qnt) assumes independent evidence for a new View. [AuditRecovery](design/AuditRecovery.qnt) checks two pages and two lanes. Backup completeness and application data validation are outside the models. |

Only [OneSlot](design/OneSlot.qnt) checks eventual acknowledgement. It
assumes both databases recover and stay available, the dependency is
valid, and the View and Action each keep getting turns. Each `initStuck…`
must produce a cycle that violates this property.

Quint 0.35 cannot translate multiple initializers sharing an action to
TLC (QNT409). For each finite design check, [check.mjs](check.mjs) keeps
the selected initializer and omits other initializers and fixed runs in a
temporary copy. Keep each initializer on one line with two leading spaces
and indent continuations of `run` by four spaces. Write fault actions as
`action initFaultName = …`, `action initStuckName = …` or, for induction,
`action stepFaultName = …` without type annotations. The runner rejects
faults it cannot enumerate.

## Search for more failures

`go test` runs the fuzz tests on fixed seeds. To try others:

    go test -run '^$' -fuzz FuzzCommands -fuzztime 1m .
    go test -run '^$' -fuzz FuzzDelivery -fuzztime 1m .
    scripts/with-test-db postgres -- go test -run '^$' -fuzz FuzzPostgresCell -fuzztime 1m .
