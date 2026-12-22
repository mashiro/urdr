# Protocol models

`mise run test:proofs` checks these TLA+ models with TLC. `mise run check`
and CI run it too. mise installs the pinned Java and TLC on the first run.

Each model covers a protocol whose steps interleave between processes.
The table names the Go code that takes each step and the tests that run
the real code. The task fails when one of those functions no longer
exists. Change the model in the same change as the protocol.

| Model | Protocol | Go code | Tests |
| --- | --- | --- | --- |
| [Decisions](Decisions.tla) | Two clients decide on one stream, conflict, retry and recover a lost reply. | `executeRemote`, `CommitAtomic`, `LookupDecision` | `FuzzCommands`, `TestConcurrentReplay` |
| [Grants](Grants.tla) | Workers lease, handle and acknowledge a shard across an expired lease, a partial acknowledgement, a pause and a new handler version. | `PullDelivery`, `Ack`, `PauseSubscriber`, `SetHandlerVersion`, `deliverCell` | `FuzzDelivery`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Checkpoint](Checkpoint.tla) | A client of the event service saves its cursor after it handled an event, and restarts. | `follow` | `TestASubscriberHandlesEachEventAndKeepsItsPlace`, `TestASubscriberNamingAShardTwiceReceivesItsEventsOnce` |
| [Cells](Cells.tla) | Two FoundationDB databases bind their sources. Workers copy events to SQL before they acknowledge them. | `copyAndAdvance`, `Save` | `TestCells`, `TestRecovery`, `TestSourceScope` |
| [Stamps](Stamps.tla) | FoundationDB transactions commit decisions in groups, and a reader resumes between events of one transaction. | `commitPacket`, `commitStampedGroup`, `stampedPage` | `TestPacket`, `TestBlockPositions`, `TestPacketWidth`, `TestRecovery` |
| [Domain](Domain.tla) | Streams of two types share an ID and a command ID in one domain. | `Shard`, `streamKey` | `TestDomain`, `TestTypedPacket`, `TestDecisionIndexNeedsEveryDecision` |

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
