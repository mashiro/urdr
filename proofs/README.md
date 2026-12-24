# Protocol models

`mise run test:proofs` checks these TLA+ models with TLC. `mise run check`
and CI run it too. mise installs the pinned Java and TLC on the first run.

Each model covers a protocol whose steps interleave between processes.
The table names the Go code that takes each step, by package directory
(`urdr` is the root), and the tests that run the real code. The task fails
when one of those functions no longer exists there. Change the model in the same change as the protocol.

| Model | Protocol | Go code | Tests |
| --- | --- | --- | --- |
| [Decisions](Decisions.tla) | Two clients decide on one stream, conflict, retry and recover a lost reply. | `urdr.executeRemote`, `store/postgres.CommitAtomic`, `store/postgres.LookupDecision`, `store/foundationdb.CommitAtomic`, `store/foundationdb.LookupDecision` | `FuzzCommands`, `TestConcurrentReplay` |
| [Grants](Grants.tla) | Workers lease, handle and acknowledge a shard across an expired lease, a partial acknowledgement, a pause, a contract mismatch and a new handler version. | `internal/cellstate.Registration`, `urdr.deliverCell`, `store/postgres.PullDelivery`, `store/postgres.Ack`, `store/postgres.PauseSubscriber`, `store/postgres.SetHandlerVersion`, `store/foundationdb.PullDelivery`, `store/foundationdb.Ack`, `store/foundationdb.PauseSubscriber`, `store/foundationdb.SetHandlerVersion` | `FuzzDelivery`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Halts](Halts.tla) | An audit halts a damaged lane while an operator clears it and workers of other contracts ask for grants or register. The contract can get lost. | `store/foundationdb.auditLanes`, `store/foundationdb.subscriber`, `store/foundationdb.recordStart`, `store/foundationdb.StartSubscriber`, `store/foundationdb.PullDelivery`, `internal/cellstate.registered`, `internal/cellstate.Register` | `TestHaltedLaneKeepsItsGroup`, `TestClearedLaneWaitsForItsGroup`, `TestClearedReactorWaitsForItsRegistration`, `TestStartRecordOutlivesTheLanes`, `TestAuditLeavesARepairedLane` |
| [Parking](Parking.tla) | A failed event parks its stream. The shard goes on without it while retries bring the stream up to the checkpoint. | `urdr.deliverCell`, `internal/cellstate.Changes`, `store/postgres.pullParked`, `store/postgres.settleGrant`, `store/foundationdb.reserveParked`, `store/foundationdb.settle` | `TestRandomParkingWithCrashes`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Tokens](Tokens.tla) | A subscriber starts from another one or from the end of the log, also again after an operator cleared its lane, and a wait asks whether it handled everything that a command wrote. | `internal/cellstate.PassedStatus`, `internal/cellstate.Copy`, `store/postgres.Passed`, `store/postgres.StartSubscriber`, `store/foundationdb.Passed`, `store/foundationdb.StartSubscriber`, `store/foundationdb.forgetDelivery` | `TestMemoryCell`, `FuzzPostgresCell`, `FuzzFoundationDBCell`, `TestClearedLaneForgetsItsFormerRange`, `TestClearedLaneRetriesFailures` |
| [Checkpoint](Checkpoint.tla) | A client of the event service saves its cursor after it handled an event, and restarts. | `subscriber.follow` | `TestASubscriberHandlesEachEventAndKeepsItsPlace`, `TestASubscriberNamingAShardTwiceReceivesItsEventsOnce` |
| [Cells](Cells.tla) | Two FoundationDB databases bind their sources. Workers copy events to SQL before they acknowledge them. | `store/foundationdb.copyAndAdvance`, `store/foundationdb/internal/history.Save` | `TestCells`, `TestRecovery`, `TestSourceScope` |
| [Stamps](Stamps.tla) | FoundationDB transactions commit decisions in groups, and a reader resumes between events of one transaction. | `store/foundationdb.commitPacket`, `store/foundationdb.commitStampedGroup`, `store/foundationdb.stampedPage` | `TestPacket`, `TestBlockPositions`, `TestPacketWidth`, `TestRecovery` |
| [Domain](Domain.tla) | Streams of two types share an ID and a command ID in one domain. | `store.Shard`, `store/foundationdb.streamKey` | `TestDomain`, `TestTypedPacket`, `TestDecisionIndexNeedsEveryDecision` |

[cases](cases) lists every configuration with its expected result. `pass`
means that no reachable state breaks an invariant. The others inject a
fault that must break the invariant they name, which shows that the model
can detect it.

These are safety checks within small bounds, such as two clients or three
events. They do not show progress, performance, or that the database
isolates transactions. Command replay, snapshots and upcasting are
sequential, so `FuzzCommands` checks them on the real code and no model
repeats them.

## Search for more failures

`go test` runs the fuzz tests on fixed seeds. To try others:

    go test -run '^$' -fuzz FuzzCommands -fuzztime 1m .
    go test -run '^$' -fuzz FuzzDelivery -fuzztime 1m .
    scripts/with-test-db postgres -- go test -run '^$' -fuzz FuzzPostgresCell -fuzztime 1m .
