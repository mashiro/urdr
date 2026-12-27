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
Apalache (including TLC) and the Quint evaluator. Their versions are in
`mise.toml`, under `[tasks."test:proofs".tools]`. The task shares one Apalache
server on the loopback interface across checks. The first run needs
network access to install the tools. No database is needed.

CI caches successful checks by model. To reuse results locally, set
`URDR_PROOF_CACHE` to an absolute directory outside the checkout. Leave it
unset to run the checks from scratch.

    URDR_PROOF_CACHE="$HOME/.cache/urdr/proofs" mise run test:proofs

Each entry covers one model's source, expected states, invariants, tests
and fault cases. All entries become invalid when the checker, the TLC
configuration or the mise task changes, or when `mise.lock` has another
version or checksum for Node.js, Quint with its npm dependencies, the
evaluator, Apalache or Java. A change to `mise.toml` does the same, except
in `[tools]` for the other tools. The operating system and CPU type also
count. Models that import other modules always run. A full cache hit skips
starting Apalache. The task still checks the Go references and, on a full
run, the model list.
Editing Go alone does not change the model. Update the model when the
protocol changes.

## Current protocols

Each model covers a protocol whose steps interleave between processes.
The table names the Go code that takes each step, by package directory
(`urdr` is the root), and the tests that run the real code. The task fails
when one of those functions no longer exists there.
Change the model in the same change as the protocol.

| Model | Protocol | Go code | Tests |
| --- | --- | --- | --- |
| [Decisions](protocol/Decisions.qnt) | Two clients decide on one stream, conflict, retry and recover a lost reply. | `urdr.executeRemote`, `store/postgres.CommitAtomic`, `store/postgres.LookupDecision`, `store/foundationdb.CommitAtomic`, `store/foundationdb.LookupDecision` | `FuzzCommands`, `TestConcurrentReplay` |
| [Relay](protocol/Relay.qnt) | A shard-ordered relay offers three messages from two streams. It can acknowledge the confirmed prefix or lose the grant before it does. | `urdr.deliverCell`, `urdr.Publish` | `TestShardOrderedRelayWaitsForEachAcceptance` |
| [Emission](protocol/Emission.qnt) | Writers of two releases store events while an operation closes a stream type, finds the end of the shards, rebuilds claims, waits for required processing and switches the rules. An audit stops the Cell, and a repeated command reads ahead. | `internal/emission.BeginEmissionChange`, `internal/emission.RebuildClaims`, `internal/emission.ActivateEmission`, `internal/emission.AbortEmission`, `internal/emission.CheckDecision`, `urdr.underContract`, `urdr.permitWork`, `urdr.Complete`, `store/postgres.SetVersion`, `store/postgres.verify`, `store/foundationdb.SetVersion`, `store/foundationdb.admit`, `store/foundationdb.halt`, `store/foundationdb.commitStampedGroup` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestHaltConflictsWithEveryChange`, `TestHintedPacketSeesTheCell`, `TestUpcasterVersion`, `TestClaimRulesChangeUnderWrites`, `TestChangeWaitsForRequiredProcessing` |
| [Handover](protocol/Handover.qnt) | An operation gives a group to a new release and splits a handler off, while a worker of the former release handles, parks, sends and gives its grant back, loses it and goes on, and an operator omits a parked event in two steps. Pages and calls of an ended operation arrive late. | `internal/emission.FreezeGroups`, `internal/emission.settled`, `internal/emission.omitting`, `internal/emission.MoveGroups`, `internal/emission.install`, `internal/emission.undo`, `internal/emission.ActivateEmission`, `internal/emission.AbortEmission`, `internal/cellstate.CheckSubscriber`, `internal/cellstate.CheckEffect`, `internal/cellstate.CheckSteps`, `internal/cellstate.TimerCause`, `urdr.advance`, `urdr.standBy`, `store/postgres.SetLanes`, `store/postgres.Fence`, `store/postgres.Fork`, `store/postgres.granted`, `store/foundationdb.SetLanes`, `store/foundationdb.Fence`, `store/foundationdb.Fork`, `store/foundationdb.granted` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestReplaceAction`, `TestSplitAction`, `TestReplaceWaitsForTheWorker`, `TestRestore` |
| [Dependencies](protocol/Dependencies.qnt) | An operation splits the handler off that waits for a View, ends its work, or makes another handler wait. Meanwhile an operator omits the update of a stored event and the View moves to another generation. | `internal/emission.waits`, `internal/emission.waited`, `internal/emission.moveWaits`, `internal/emission.begin`, `internal/emission.closeView`, `internal/emission.ReserveOmission`, `internal/emission.drained` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestSplitMovesTheWaitForAView` |
| [Lanes](protocol/Lanes.qnt) | A change of the contract waits for the progress of a subscriber on FoundationDB while the subscriber goes on, parks an event, or is halted, cleared and started again, while the parked stream is deleted, and while the control record changes. | `internal/emission.ActivateEmission`, `store/foundationdb.Handled`, `store/foundationdb.anyParked`, `store/foundationdb.Group`, `store/foundationdb.relyOn`, `store/foundationdb.setBack`, `store/foundationdb.writeLanes`, `store/foundationdb.indexDelivery`, `store/foundationdb.auditLanes`, `store/foundationdb.eachControl` | `TestChangeGoesOnBesideDelivery`, `TestChangeConflictsWithWhatItReliesOn`, `TestChangeWaitsForItsCut`, `TestChangeLooksForParkedStreams` |
| [Pages](protocol/Pages.qnt) | Two processes rebuild claims in pages that can end in the middle of a stream, while streams are deleted and answers get lost. | `urdr.claims`, `internal/emission.RebuildClaims`, `store/postgres.Claim`, `store/foundationdb.Claim` | `TestDeletingAStreamBetweenPagesOfClaims`, `TestClaimsForStoredEvents` |
| [Lists](protocol/Lists.qnt) | Two streams change their rows in a list with their events, one leaves it and one is deleted, while a client reads it in pages. | `urdr.rowChanges`, `store/postgres.queueRows`, `store/postgres.ListRows`, `store/foundationdb.writeRows`, `store/foundationdb.ListRows` | `celltest.checkRows`, `celltest.checkRowPages`, `celltest.checkRowOrder`, `celltest.checkRowRace`, `TestAListHasEveryCommandThatReturned` |
| [ListReads](protocol/ListReads.qnt) | More rows are outdated than a page tells, and commands of another release go on. A reader goes once through the marks there are at its call and stores rows of streams that may have changed again, while another process stores a late one. | `urdr.read`, `urdr.eachOutdated`, `internal/emission.StoreRows`, `store/postgres.StoreRows`, `store/foundationdb.StoreRows` | `celltest.checkRowsBehind`, `celltest.checkManyOutdated`, `TestAPageBehindManyCommands` |
| [ListDecisions](protocol/ListDecisions.qnt) | Commands read the rows under one or two values and are decided on them, while others add, change and remove rows. A release with another version of the list runs beside them and leaves rows outdated. | `urdr.decideOn`, `urdr.executeRemote`, `internal/emission.Reads`, `store/postgres.readReadCheck`, `store/foundationdb.checkReads` | `celltest.checkRowReads`, `celltest.checkRowReadRace`, `TestDecidingOnAList`, `TestDecidingOnTwoValues`, `TestLoadingRowsAgain`, `TestDecidingWhileAListChanges`, `TestDecidingBesideAReleaseWithoutTheList`, `TestDecidingAfterAReleaseWithAnotherApply`, `TestDecidingBesideAReleaseThatMissesAnEvent` |
| [ListStates](protocol/ListStates.qnt) | A release with another state of the same events declares that the rows of a list stay the same. It compares them with the stored ones before it serves, and then makes the rows of both releases. The declaration can be wrong. | `urdr.fillPage`, `urdr.compareClaims`, `urdr.otherVersions`, `urdr.stateFor`, `urdr.executeRemote`, `internal/emission.Makes`, `internal/emission.CheckRows` | `TestDecidingWhileTheStateChanges`, `TestTheRowsAreNotTheSame`, `TestTheRowsDifferLater`, `TestCommandsWhileTheRowsAreCompared`, `TestAnEventThatTheFormerReleaseMisses`, `TestTheFirstCommandBesideANewRelease` |
| [UnknownEvents](protocol/UnknownEvents.qnt) | A new release stores an event that the former one does not know. Both decide on streams and on the rows of a list, and store snapshots. The contract can change between a decision and its commit. | `urdr.knows`, `urdr.known`, `urdr.openEvents`, `urdr.toDecideOn`, `internal/emission.Unseen`, `internal/emission.CheckDecision` | `celltest.checkEmissionExtend`, `celltest.checkEmissionUnused`, `TestADecisionNeedsEveryEventOfItsStreams`, `TestAnUpcasterDoesNotGetAnUnknownEvent`, `TestNoSnapshotMissesAnEvent`, `TestSnapshotsWithoutAnIgnorableEvent`, `TestAnEventBetweenADecisionAndItsCommit`, `TestRowsNeedEveryEventOfTheirStreams`, `TestAnIgnorableEventHoldsNobodyUp`, `TestANewEventIsReleasedInTwoSteps` |
| [LivingReleases](protocol/LivingReleases.qnt) | Processes of two releases record what they know, are paused, crash and stop. An old one refuses a command for an event that it does not know, and tells whether another process can decide it. A check before a deployment looks at the processes at work. | `urdr.present`, `urdr.recordProcess`, `urdr.listProcesses`, `urdr.nobodyKnows`, `internal/emission.RecordProcess` | `celltest.checkProcesses`, `TestAClientDoesNotLookForAReleaseThatDoesNotRun`, `TestANewEventIsReleasedInTwoSteps` |
| [LaterWork](protocol/LaterWork.qnt) | A handler meets an event that its release does not know. Its own event waits for a process that knows it, which can come at any time, while the process that is behind goes on with the others. | `urdr.failed`, `urdr.canHandle`, `urdr.drop`, `urdr.learn`, `internal/cellstate.Retry`, `internal/cellstate.Ready`, `internal/cellstate.Unmet`, `store/postgres.pullParked`, `store/foundationdb.reserveParked` | `TestWorkGoesOnBesideAReleaseWithANewEvent`, `TestAViewWaitsForAnIgnorableEvent`, `TestAWorkerDropsAnEventThatItCannotHandle`, `TestAWorkerAsksForWhatWaitsLikeAnEventThatItHandled`, `TestAnEventWaitsForAWorkerThatKnowsIt`, `celltest.checkParkLaterRelease`, `celltest.checkParkLaterRoom`, `celltest.CheckOverdueForLater`, `TestAWaitDoesNotCountForGivingUp`, `TestASendGoesToTheReleaseThatKnowsTheEvent`, `TestAScheduledCommandOfALaterReleaseIsTriedSoon` |
| [ListVersions](protocol/ListVersions.qnt) | Two releases store events while one of them registers another version of a list and makes its rows from the stored events. No command waits. Streams are deleted, rows arrive late or twice, and an operator retires the version and it comes back. | `internal/emission.Rows`, `internal/emission.StoreRows`, `internal/emission.RetireLists`, `store/postgres.StoreRows`, `store/foundationdb.StoreRows`, `urdr.overlay`, `urdr.fillPage` | `celltest.checkRowVersions`, `celltest.checkRowOperation`, `celltest.checkManyOutdated`, `TestAListOfStoredEvents`, `TestARunningAppMakesTheRows`, `TestAPageWithRowsOfTheReader` |
| [RecoverOmissions](protocol/RecoverOmissions.qnt) | Registration restores exclusions before delivery, checks surviving evidence and protects dependent Actions. A generation with another ledger than the public one is refused. | `urdr.restoreOmissions`, `internal/emission.keepsSkips`, `internal/emission.acceptGeneration`, `receipts/postgres.RestoreOmission` | `TestRecoverViewOmissions`, `TestRecoverReservedOmission`, `TestRecoverOmissionsInTheSameGeneration`, `TestAnotherSkipLedgerIsRefusedForANewGeneration`, `TestMemoryCell` |
| [Omissions](protocol/Omissions.qnt) | An operator pins a failed update and revokes its grant. A cancelled attempt cannot pin the failure later. The old worker can still commit first. The Cell reports only the winner confirmed outside the backup. | `ops.OmitFailed`, `internal/cellstate.Change`, `recovery.FinishSkip` | `TestOmittingAFailedUpdate`, `TestOperatorRecoversAnAppliedUpdate`, `TestAnOmissionRevokesTheOutstandingRetry`, `TestInterruptedOmissionRelease` |
| [EpochRegistry](protocol/EpochRegistry.qnt) | Two restores share one registry. An interrupted write may spend the name. Only one copy can open, including when the backup was taken in isolation. | `internal/restore.Reserve`, `internal/restore.Activate`, `celltest.checkEpochReuse` | `TestEpochDirectory`, `TestRestore` |
| [Epochs](protocol/Epochs.qnt) | Two commands read, decide and commit through Apps that were opened before and after the Cell was restored to a backup with other events at the same version. Answers get lost, and handlers send commands through a later App and write timers and steps. | `urdr.executeRemote`, `urdr.underContract`, `urdr.refuseFormer`, `urdr.stateIn`, `urdr.undecided`, `internal/emission.CheckState`, `store/postgres.inEpoch`, `store/foundationdb.running` | `TestRestoreDuringACommand`, `TestRestoreDropsTheWorkOfTheFormerEpoch`, `TestRestoreDuringAnEmissionChange`, `TestRestore` |
| [Duplicates](protocol/Duplicates.qnt) | Copies of one request and requests with other command IDs run at once, in one process that gives them turns and in another one. Some are canceled while they wait. The handler cannot decide on the state that the request leaves. | `urdr.executeRemote`, `urdr.lookupOrHistory`, `urdr.decidedMeanwhile`, `internal/engine.JoinCopies`, `internal/engine.EndTurn`, `internal/engine.TakeTurns`, `store/postgres.CommitDecision`, `store/foundationdb.CommitDecision` | `TestAWaitingDuplicateGetsTheDecision`, `TestADuplicateInAnotherProcessGetsTheDecision`, `TestAWaitAloneLooksNothingUpAgain` |
| [Erased](protocol/Erased.qnt) | After either target of a retained decision is erased, a replay fails and a matching lookup can recover the verdict without a response body. | `internal/cellatomic.Erased`, `internal/cellatomic.ErasedProof`, `urdr.Lookup` | `TestADecisionSurvivesTheErasureOfAStream`, `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell` |
| [EffectAttempts](protocol/EffectAttempts.qnt) | One Action send, two attempts and two grants. Only the winner may send. Confirmation requires the current attempt and grant. An undecided attempt blocks passage. A restore cannot authorize a new attempt. While the lane is paused and has no grant, an operator can record a decision for the last attempt, and do nothing else. Assumes a deduplicating destination. | `internal/cellstate.RecordEffect`, `internal/cellstate.Reconcile`, `urdr.deliver`, `ops.ReconcileSend` | `celltest.checkReconciled`, `celltest.checkRestoredSends`, `TestAnOperatorReconcilesASendOfAPausedAction`, `TestReconcilingAnUndecidedSendLeavesItOpen`, `TestAnOperatorReconcilesASendFromBeforeARestore`, `TestEffectAttempt`, `TestActionFindsTheDecisionAfterRestart`, `TestActionRetriesALostStartBeforeAcknowledging`, `TestNoNewAttemptFromABackup` |
| [EffectKinds](protocol/EffectKinds.qnt) | One release sends a command of its App for an effect, and another one a request to another application. Both begin at one place that belongs to the effect. The first has the effect, and the other one takes over its decision or finishes its request. A process can lose its grant at any time. Assumes that the destination decides a request once. | `internal/cellatomic.SentEffect`, `internal/cellstate.Begins`, `urdr.finishSent`, `urdr.adopt`, `store/foundationdb.begin`, `store/postgres.begin` | `celltest.checkEffectKinds`, `celltest.checkEffectKindRaces`, `TestAnEffectIsACommandOrARequest` |
| [EffectOutcomes](protocol/EffectOutcomes.qnt) | Two releases send another command for one effect of an event, on another stream or with another content. Their processes stop at any time, and someone deletes the streams. The Cell keeps one outcome for the effect, and a release learns when that is not of its own request. The Cell forgets the outcome only after its retention, once the Action that has the handler has passed the event, and the one from which a release removed it, since going back puts it back, and after waiting for the attempts from before. Assumes that an attempt ends within that wait. | `internal/cellatomic.Home`, `internal/cellatomic.Adopted`, `urdr.send`, `urdr.adopted`, `store/foundationdb.effect`, `store/foundationdb.effectsDone`, `store/foundationdb.width`, `store/postgres.purgeEffects` | `celltest.checkEffectOutcomes`, `celltest.checkEffectOutcomeRaces`, `celltest.checkKeptUntilDecideBefore`, `celltest.RunRemovedHandler`, `TestASendIsNotRepeatedAfterTheRetention`, `TestPurgeOfEffectsThatWait`, `TestThePurgeKeepsTheOutcomeOfAnEffectThatWaits`, `TestAReleaseThatChangesASendRepeatsNone`, `TestASendRefusesASecondCommandUnderItsName` |
| [FormerSends](protocol/FormerSends.qnt) | A RemoteCommand has sent for an event, and another release handles the event again. It sends to another destination, or not at all, and may not know the destination of the first request. Processes lose their grant at any time and still send what they recorded. One request is decided, the event is not done before its decision is recorded, and nothing is taken for decided that is not known to be. Assumes a deduplicating destination. | `urdr.finish`, `urdr.finishSends`, `urdr.NewRemoteCommand`, `internal/cellstate.UndecidedSends`, `internal/cellstate.Delivery` | `celltest.checkActionSkip`, `TestASplitKeepsSends`, `TestAReleaseThatChangesARemoteSendFinishesIt`, `TestASendToAnUnknownDestinationWaits`, `TestAFormerSendWaitsForItsHandler`, `TestGoingBackRepeatsNoFormerSend`, `TestAProcessThatLosesItsGrantRecordsNoFormerSend` |
| [ArchivedDecisions](protocol/ArchivedDecisions.qnt) | An identified operator can recover a forgotten decision after expiry. The archive must contain the original decision for the same input. Assumes a trusted archive. | `urdr.lookupWork`, `ops.ReconcileSend`, `ops.ConfirmWork` | `TestReconcileArchivedDecision` |
| [SendLookups](protocol/SendLookups.qnt) | A send with an unknown outcome is made again only after the destination has answered a lookup without a decision. A failed lookup sends nothing, and a decision is used. | `urdr.RemoteCommand.deliver` | `TestASendAfterAnOutageLooksUpFirst`, `TestActionRetriesALostStartBeforeAcknowledging` |
| [SendRecords](protocol/SendRecords.qnt) | The record of a send loses its request with the decision and not before. The rest goes after the retention, once the event is done, together with the note that no command is decided for the effect. No send is made twice, and no record without a decision goes. | `internal/cellstate.DecideSend`, `store/postgres.purgeEffects`, `store/foundationdb.clearSends` | `TestARemovedHandlerFindsWhatItSent`, `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell` |
| [RestoredSends](protocol/RestoredSends.qnt) | A send that a restore puts back stays until an Action that is registered later has handled the event, also when the former owners have passed it or come back before. It goes once nobody asks for it any more. | `internal/cellstate.waits`, `store/postgres.purgeEffects`, `store/foundationdb.releaseSends` | `TestRestoredCollection`, `TestWaitingSendsHoldUpNothing` |
| [ErasedSends](protocol/ErasedSends.qnt) | An Action sends for an event while its stream is erased or deleted without waiting for that Action. The erasure reads first and commits later. It is refused while a send has no decision, and nothing is sent after it. | `internal/cellstate.CanDelete`, `internal/emission.DecideErasure`, `store/foundationdb.checkSubscribers`, `store/foundationdb.RecordEffect`, `store/postgres.checkSubscribers` | `celltest.checkErasureSends`, `TestErasuresMeetSends` |
| [DecisionProof](protocol/DecisionProof.qnt) | A prepared decision on two streams survives ordinary outcome collection. Erasure of either target permits only a matching, authorized lookup. Assumes one epoch and one request. | `internal/cellatomic.ProofKey`, `internal/cellatomic.ConfirmErased` and the three commit paths | `celltest.CheckErasedProof`, `TestProofIdentity` |
| [ClaimAudit](protocol/ClaimAudit.qnt) | A valid claim run needs one recorded winner per value, a matching owner and no unresolved commands. | `tools/fleet/fdbload.checkClaims`, `tools/fleet.verify` | `TestNativeClaims`, `TestClaimConflict`, `TestVerifyClaimEvidence` |
| [LoadAudit](protocol/LoadAudit.qnt) | Each operation keeps its identity across attempts. Completion needs decisions and delivery through the cut. | `tools/fleet/fdbload.project`, `tools/fleet/fdbload.wait`, `store/foundationdb.DecisionEvents` | `TestAttemptLedger`, `TestReceiptsByEvent`, `TestUnknownIsNotDrained`, `TestNative` |
| [MovedWork](protocol/MovedWork.qnt) | A settled decision follows its processing ID across a split. A pending send stays with its owner. A decision that the next owner copies first keeps the owner of its attempts. | `internal/cellstate.RepairWork`, `recovery.visitWork` | `TestRestoreActionWork`, `TestConfirmActionWork` |
| [RequestPages](protocol/RequestPages.qnt) | An operator pages through the requests on two shards, the newest first, while others add some. Two requests can have the same time. | `internal/cellstate.Requests`, `internal/cellstate.requestID` | `TestRequestPagesHaveEachEntryOnce`, `celltest.checkRequests` |
| [SkipCounts](protocol/SkipCounts.qnt) | An operator, a worker that gives up and a confirmed application each decide events of a shard and its parked stream. Only what an operator skipped counts, once, with the acknowledgement that passes it. Without deletion and restore. | `internal/cellstate.OperatorSkips` | `celltest.checkOutstanding` |
| [ParkingFull](protocol/ParkingFull.qnt) | Workers of two releases with different limits park, retry and resolve streams of a shard. The time since when the parking is full neither moves nor stays behind. Without deletion of a parked stream. | `internal/cellstate.Limited`, `internal/cellstate.Filled` | `celltest.checkOutstanding` |
| [AuditAge](protocol/AuditAge.qnt) | The mark of the log audit of one Cell, read with one clock. Only damage reports as damage, whatever the clock says, and only a success that has not expired as fresh. | `store/foundationdb.ReadAudit`, `store/foundationdb.publishAudit` | `TestAuditStatus`, `celltest.checkAudit` |
| [OperationHistory](protocol/OperationHistory.qnt) | Two processes with different clocks take one operation through its stages, repeat requests whose answers got lost and stop. A handover can go back to an earlier stage. The history has every stage that committed once and in order. | `internal/emission.recordChange`, `internal/emission.recordSwitch`, `internal/cellstate.StageAudits` | `TestAStageComesAfterTheOneBefore`, `celltest.checkOperations`, `celltest.checkHandoverStatus` |
| [RunningOperations](protocol/RunningOperations.qnt) | A change of the contract, with a handover or without, and the omissions of two operators begin, repeat and end. The list has every omission that is reserved once, and a later stage keeps the beginning. One Cell. | `internal/emission.ReadOperations`, `internal/emission.ChangeStage`, `internal/emission.setReserved` | `celltest.checkOperations`, `celltest.checkHandoverStatus` |
| [LedgerStatus](protocol/LedgerStatus.qnt) | Migrate makes three shards require a timer ledger one after the other and can stop on the way. The directory can be away or be replaced by an empty one. The status reads the first and the last shard. It shows a ledger as ready only if every shard requires it and it answers with the same identity. | `internal/adminsvc.timers`, `internal/adminsvc.state`, `internal/cellstate.Enroll` | `TestStatusTellsWhetherTheLedgersAreThere` |
| [WorkAdoption](protocol/WorkAdoption.qnt) | An Action begins to record its work after some attempts. An open send stops the change, and a decision that is read again is copied without starts that nobody recorded. | `urdr.saveWork`, `recovery.visitWork`, `internal/emission.settled` | `TestRecordWorkAfterRetries`, `TestWorkHistory` |
| [WorkEvidence](protocol/WorkEvidence.qnt) | A rollback can lose a branch, an attempt or a decision. A send needs external evidence of its choice and attempt. | `urdr.saveWork`, `recovery.RecordWork`, `recovery.RestoreWork`, `internal/cellstate.RepairWork` | `TestEvidenceBeforeUsingActionWork`, `TestRestoreActionWork`, `TestConfirmActionWork` |
| [WorkGaps](protocol/WorkGaps.qnt) | Evidence names an event that the restore removed, or processing that the backup never registered. An operator accounts for it before the first page of the import. An open send needs its decision if a later release can get the event again. | `recovery.ReviewWork`, `recovery.ReconcileWork`, `recovery.RestoreWork`, `internal/cellstate.CheckWork`, `internal/cellstate.RepairWork`, `internal/logposition.Lost` | `TestRestore`, `TestRestoreWorkWithGaps`, `TestReconcileWork`, `TestLostEvents` |
| [ActionSteps](protocol/ActionSteps.qnt) | Two workers choose results under successive grants for one processing ID. The first result survives a change of group. Sweep only after passage. Assumes one epoch. | `internal/cellstate.recordStep`, `urdr.collectActionStep` | `TestActionUsesFirstStepResult`, `TestActionStepCleanupAfterLostAck`, `celltest.checkActionStep` |
| [ActionSkips](protocol/ActionSkips.qnt) | One retained event, a rollback that loses its skip and an owner change. An outside ledger guards the skipped processing ID without blocking a different ID. Preparation, commit and confirmation refuse a standby ledger. | `internal/cellstate.SkipAction`, `urdr.loadActionSkips`, `urdr.pinSkips`, `internal/emission.keepsSkips` | `TestStandbyCannotSkip`, `TestActionChecksLedgerAtStartup`, `TestDurableActionSkip`, `TestAnotherSkipLedgerIsRefusedAfterARestore`, `TestAnUnconfirmedSkipStopsOnlyItsOwnerAfterRestore` |
| [SkipDirectory](protocol/SkipDirectory.qnt) | The path of a skip ledger can change between operations. Verification and access share the open directory. | `recovery.checkLedger`, `recovery.writeSkip`, `recovery.visitSkips` | `TestSkipLedgerIdentity`, `TestActionSkipLedger`, `TestOmittingAFailedUpdate` |
| [Timers](protocol/Timers.qnt) | Two reservations use one name one after the other. Two processes race for the attempts of a firing, stop and go on late, while clients cancel and an operator gives up. | `internal/cellstate.Change`, `internal/cellstate.reserve`, `internal/cellstate.cancel`, `internal/cellstate.claim`, `internal/cellstate.settle`, `internal/cellstate.decide`, `internal/cellstate.FireDue`, `internal/cellatomic.OutcomeExpiry`, `store/postgres.ChangeTimer`, `store/foundationdb.ChangeTimer` | `TestPostgresCell`, `TestFoundationDBCell`, `TestATimersCommandCommittedBeforeACrashRunsOnce`, `TestARunLeavesTheScheduleThatReplacedItAlone`, `TestNothingIsDecidedAfterItExpired` |
| [MovedCommand](protocol/MovedCommand.qnt) | A scheduled command fires while two releases run that choose another stream for it. Their processes decide it, move it to their own stream, stop at any time and go on late, while someone deletes the streams. | `internal/cellstate.tries`, `urdr.fire`, `urdr.move`, `urdr.commitMove`, `internal/engine.MovedTo`, `internal/cellatomic.OutcomeExpiry` | `TestADueCommandRunsOnTheStreamsOfTheReleaseThatRunsIt`, `TestACommandThatAnotherReleaseDecidedDoesNotRunAgain`, `TestAMovedCommandGoesBackWithTheRelease`, `TestTwoReleasesRunEachCommandOnce`, `TestAMovedCommandIsNotTakenForDecidedAfterARestore`, `TestARolledBackReleaseLeavesTheCommandToTheFormerOne`, `TestAStreamWithAMovedCommandIsNotDeleted`, `TestTheRecordOfAMoveDoesNotExpire` |
| [TimerScan](protocol/TimerScan.qnt) | A damaged row in the due index leaves timers on both sides reachable and the error visible. | `internal/cellstate.due`, `internal/cellstate.FireDue` | `TestDamagedDueIndex` |
| [TimerLedger](protocol/TimerLedger.qnt) | One reservation, one backup and two restores. The Cells of all epochs stay open and share a ledger outside the backup. Cancellation, firing and rebooking race and stop between the ledger and the Cell. | `internal/cellstate.ChangeTimer`, `internal/cellstate.committed`, `internal/cellstate.write`, `internal/cellstate.unfired`, `internal/cellstate.RebookLost`, `recovery.JudgeTimer`, `recovery.RecordTimer` | `TestRestore`, `TestMemoryCell`, `TestTimerLedgerLetsAFiringOrARebookingWin`, `TestJudgeTimerFollowsEveryRebooking` |
| [StepTypes](protocol/StepTypes.qnt) | A release reads a step as another type than the one that is recorded. It runs nothing again and reads nothing wrong. The event is kept until a release asks for the recorded type, and only failures of the event itself count for giving up on it. | `internal/cellstate.StepTypeError`, `internal/cellstate.failure`, `urdr.unreadStep`, `urdr.failed` | `celltest.checkParkUnreadStep`, `TestAReleaseThatChangesTheTypeOfAStepWaits`, `TestAReleaseChangesAStep` |
| [OptionalSkip](protocol/OptionalSkip.qnt) | One failed Action event. A skip requires every matching handler to be optional and all sends resolved. The skip records history, revokes the grant and prevents another reservation. Covers one epoch. | `internal/cellstate.authorizeSkip`, `internal/cellstate.skipped` | `TestOptionalActionGivesUp`, `celltest.checkActionSkip` |
| [OutcomeKeys](protocol/OutcomeKeys.qnt) | A lookup after the deadline races a proposal on the same stream. A retained outcome wins. In the absence of other writers the lookup fences just its own command ID. | `store/foundationdb.settled`, `store/foundationdb.stageStamped`, `store/postgres.AppendBatch` | `TestAnExpiredLookupLeavesAnotherCommandAlone`, `TestAnExpiredAnswerEndsAnAttemptOfAnotherProcess`, `TestAPreparedProposalKeepsItsExpiredOutcome` |
| [Resend](protocol/Resend.qnt) | A caller prepares a request, looks it up and sends it until it learns the outcome, across lost replies, old servers and Cell servers, refused callers, a handler that changes the request, a restore, a change of the target rules or of the retention, clocks that differ, forgotten outcomes, a decision of the same command without preparing it, an attempt that is held up between its last look at the clock and its commit, and a conflict that is no decision. | `urdr.Prepare`, `urdr.PrepareFixed`, `urdr.PrepareCommand`, `urdr.LookupCommand`, `urdr.ExecuteCommand`, `urdr.question`, `urdr.contractOf`, `urdr.carried`, `urdr.keep`, `urdr.begin`, `urdr.query`, `urdr.answered`, `internal/decision.Matches`, `internal/decision.Undecided`, `internal/cellatomic.CheckCommit`, `internal/cellatomic.CheckEpoch`, `internal/cellatomic.OutcomeExpiry`, `internal/cellatomic.Held`, `internal/cellatomic.CheckLookupWindow`, `internal/cellatomic.Unsettled`, `internal/cellatomic.Undecided`, `urdr.over`, `store/postgres.CommitAtomic`, `store/postgres.settled`, `store/foundationdb.CommitAtomic`, `store/foundationdb.settled`, `store/foundationdb.PurgeExpiredOutcomes` | `TestAResendKeepsItsTargetsAcrossADeployment`, `TestAResendFromBeforeARestore`, `TestOneCodeForTwoRefusals`, `TestAForeignErrorProvesNoDecision`, `TestAnOldServerDecidesNothingItIsAsked`, `TestARequestOfAnOldServerIsNotRun`, `TestAQuestionIsNeverASuccessOfTheCommand`, `TestARefusedCallerLearnsNothing`, `TestAChangedRequestIsExplained`, `TestARequestAfterAChangeIsPreparedForIt`, `TestASentRequestSurvivesNoChange`, `TestAFixedContractTakesOneRoundTrip`, `TestAPreparedRequestExpiresBeforeItsOutcome`, `TestAChangeOfTheRetentionRefusesNoCommand`, `TestAnOutcomeOutlastsItsRequest`, `TestAPreparedRequestKeepsAnOutcomeThatWasNotPrepared`, `TestAPreparedRequestKeepsAnOutcomeOfAnotherRetention`, `TestNoProcessDecidesAfterAnotherGaveUp`, `TestOneRequestRunsOnceOnTwoClocks`, `TestASendIsNotRepeatedAfterTheDestinationForgot`, `TestNothingIsDecidedAfterItExpired`, `TestAFixedContractOutlivesTheRetentionItNames`, `TestMemoryCellRetention` |
| [Grants](protocol/Grants.qnt) | Workers lease, handle and acknowledge a shard across an expired lease, a partial acknowledgement, a returned grant, a pause, a contract mismatch and a new handler version. | `internal/cellstate.Registration`, `urdr.deliverCell`, `store/postgres.PullDelivery`, `store/postgres.Ack`, `store/postgres.ReleaseGrant`, `store/postgres.PauseSubscriber`, `store/postgres.SetHandlerVersion`, `store/foundationdb.PullDelivery`, `store/foundationdb.Ack`, `store/foundationdb.PauseSubscriber`, `store/foundationdb.SetHandlerVersion` | `TestAnUnavailableBrokerDoesNotSplitOrExhaustTheBatch`, `FuzzDelivery`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [LostLeases](protocol/LostLeases.qnt) | Two processes ask for work, a shard or an attempt of a scheduled command. Answers get lost, requests arrive late and leases run out. A process ends the lease of its own request, or repeats the request for the same attempt. | `urdr.pull`, `internal/cellstate.Go`, `internal/cellstate.claim`, `store/postgres.ReleaseGrant`, `store/foundationdb.ReleaseGrant` | `TestALostAnswerLeavesNoLease`, `TestPostgresCell`, `TestFoundationDBCell` |
| [Halts](protocol/Halts.qnt) | An audit halts a damaged lane while an operator clears it and workers of other contracts ask for grants or register. The contract can get lost, and a change of the emission contract tells whether it is. | `store/foundationdb.auditLanes`, `store/foundationdb.subscriber`, `store/foundationdb.recordStart`, `store/foundationdb.StartSubscriber`, `store/foundationdb.PullDelivery`, `internal/cellstate.registered`, `internal/cellstate.Register`, `internal/cellstate.Group`, `store/postgres.Group`, `store/foundationdb.Group` | `TestHaltedLaneKeepsItsGroup`, `TestClearedLaneWaitsForItsGroup`, `TestClearedReactorWaitsForItsRegistration`, `TestStartRecordOutlivesTheLanes`, `TestAuditLeavesARepairedLane`, `TestGroupNamesTheDamagedRecord`, `TestChangeMeetsTheFirstRegistration`, `TestChangeNamesTheDamagedRecord` |
| [Parking](protocol/Parking.qnt) | A failed event parks its stream. The shard goes on without it while retries bring the stream up to the checkpoint. | `urdr.deliverCell`, `internal/cellstate.Changes`, `store/postgres.pullParked`, `store/postgres.settleGrant`, `store/foundationdb.reserveParked`, `store/foundationdb.settle` | `TestRandomParkingWithCrashes`, `FuzzPostgresCell`, `FuzzFoundationDBCell` |
| [Deletion](protocol/Deletion.qnt) | A deletion checks the lanes of its shard and commits later, while workers move and park them, retry parked streams, new subscribers start and commands write to the stream or only read it. A pull also reads first and commits later. | `store/foundationdb.beginDelete`, `store/foundationdb.checkSubscribers`, `store/foundationdb.reserveParked`, `store/foundationdb.settle`, `store/foundationdb.recount`, `store/foundationdb.CommitAtomic`, `store/foundationdb.commitStampedGroup`, `store/postgres.markDeletion`, `store/postgres.AppendBatch` | `celltest.RunDeletedReads`, `TestDeletionPassesBusyWorkers`, `TestDeletionChecksWhatChangesMeanwhile`, `TestDeletionMeetsAGrantOfItsStream`, `TestFoundationDBCell` |
| [Tokens](protocol/Tokens.qnt) | A subscriber starts from another one or from the end of the log, also again after an operator cleared its lane on one shard or on all, and a wait asks whether it handled everything that a command wrote. | `internal/cellstate.PassedStatus`, `internal/cellstate.Copy`, `store/postgres.Passed`, `store/postgres.StartSubscriber`, `store/foundationdb.Passed`, `store/foundationdb.StartSubscriber`, `store/foundationdb.forgetDelivery`, `store/postgres.createLanes` | `TestMemoryCell`, `FuzzPostgresCell`, `FuzzFoundationDBCell`, `TestLostCopies`, `TestClearedLaneForgetsItsFormerRange`, `TestClearedLaneRetriesFailures` |
| [Applied](protocol/Applied.qnt) | A tracked View records each event with its update in the application's database, across expired grants, crashes, a lost database, a halted lane and a change of the public generation. A generation becomes public only after the Cell accepted it. A query asks about the public generation and compares what the Cell says with a later snapshot of the evidence. | `urdr.bind`, `urdr.answer`, `urdr.commit`, `urdr.progress`, `urdr.check`, `urdr.settled`, `urdr.judge`, `internal/cellstate.Registration`, `receipts/postgres.Register`, `urdr.publishFirst`, `receipts/postgres.Lock`, `receipts/postgres.Save`, `receipts/postgres.Claim`, `receipts/postgres.Omit`, `receipts/postgres.Evidence`, `receipts/postgres.Snapshot` | `TestAppliedTellsWhatBecameOfACommand`, `TestAppliedNeedsEveryEventOfTheRange`, `TestAppliedNeedsBothStreams`, `TestAnOmittedUpdateNeverCommits`, `TestViewsOmitOnlyInThePublicGeneration`, `TestViewsRaceAnOmissionWithAnUpdate`, `TestRedeliveryAppliesOnce`, `TestALostApplicationDatabaseIsNoticed`, `TestARebuiltGenerationReplacesALostOne`, `TestARegistrationGoesOnWhereItStopped`, `TestTheQueryNeedsARegisteredGeneration`, `TestACandidatesTroubleStaysItsOwn`, `TestAppliedQueryFollowsThePublicGeneration`, `TestConcurrentWorkersApplyOnce`, `TestViewsHoldTheGenerationDuringAnUpdate` |
| [Views](protocol/Views.qnt) | The Cell of a tracked View is restored up to two times, and the application's database stays as it was. Old processes hold events, commit, publish and answer, while a later one or the operator gives the database the new epoch. | `urdr.register`, `urdr.accepts`, `urdr.owns`, `urdr.commit`, `urdr.settled`, `receipts/postgres.Advance`, `receipts/postgres.SetEpoch`, `urdr.publishFirst`, `receipts/postgres.Lock`, `receipts/postgres.Save`, `receipts/postgres.Claim`, `receipts/postgres.Evidence` | `TestARestoreClosesATrackedView`, `TestARestoreBeforeTheEvidenceIsRead`, `TestAnOldUpdateAfterTheDatabaseMovedOn`, `TestTheDatabaseMovesOnAfterRunningUpdates`, `TestAnOldGenerationDoesNotBecomePublic`, `TestARestoreClosesACandidate`, `TestTrackedViewBranches`, `TestViewsAcceptOneEpochOfASource`, `TestViewsCloseAnEpochAfterItsUpdates`, `TestTheFirstGenerationAfterARestoreIsPublic` |
| [Switches](protocol/Switches.qnt) | A tracked View moves to another generation and back while events are stored, grants expire and an Action waits for the public generation. Two processes run the steps, lose answers and stop anywhere. The application's database decides each operation and the Cell follows. | `urdr.begin`, `urdr.advance`, `urdr.publish`, `urdr.freeze`, `urdr.abort`, `urdr.follows`, `urdr.unmetWaits`, `internal/emission.BeginViewSwitch`, `internal/emission.PrepareViewSwitch`, `internal/emission.ActivateViewSwitch`, `internal/emission.AbortViewSwitch`, `internal/emission.CheckDecision`, `store/postgres.PullDelivery`, `store/foundationdb.PullDelivery`, `receipts/postgres.Lock`, `receipts/postgres.Save`, `receipts/postgres.Claim` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestAViewSwitchesWhileItsStreamsGoOn`, `TestASwitchToAnotherResultIsAborted`, `TestASwitchGoesOnAfterEveryInterruption`, `TestWhatHappensDuringTheComparison`, `TestAFrozenGenerationRefusesALateWorker`, `TestASwitchSaysWhatItWaitsFor`, `TestAnActionWaitsForTheGenerationItNames` |
| [Reservations](protocol/Reservations.qnt) | An operator reserves an omission, writes it and releases the reservation with requests that arrive late, again and in another order. Meanwhile the View can move to another generation and a dependent Action can start. | `internal/emission.ReserveOmission`, `internal/emission.ReleaseOmission`, `internal/emission.BeginViewSwitch`, `internal/emission.Accept`, `receipts/postgres.Omit` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestViewsOmitOnlyInThePublicGeneration` |
| [Erasures](protocol/Erasures.qnt) | An operator erases one stream from the Cell and from the tables of a tracked View. The requests arrive late, again and in another order, while commands that write to the stream or only read it, a worker without its grant, a new and a retired generation and a replay run beside them. | `internal/emission.BeginErasure`, `internal/emission.DecideErasure`, `internal/emission.ConfirmErasure`, `internal/emission.FinishErasure`, `internal/emission.AbortErasure`, `internal/emission.ReleaseErasure`, `internal/emission.acceptDuring`, `internal/emission.ended`, `store/postgres.ReadReplay`, `store/foundationdb.readReplay`, `store/foundationdb.erasing`, `store/postgres.markDeletion` | `celltest.RunDeletedReads`, `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell` |
| [ErasureLedger](protocol/ErasureLedger.qnt) | The Cell, the application's database or both go back to backups from any time of an erasure, twice. A ledger outside says what happened since. | `recovery.PrepareErasure`, `recovery.FinishErasure`, `internal/emission.Reconcile`, `internal/emission.InspectErasures`, `urdr.advance`, `urdr.eraseAgain`, `urdr.checkErased` | `TestErasureDirectory`, `TestAnErasureWaitsForItsLedger`, `TestTrackedViewErasures`, `TestRestore` |
| [ErasureTimers](protocol/ErasureTimers.qnt) | An erasure is decided while callers reserve commands on the stream, its last events schedule some, and others wait, fire, are tried again, move to another epoch or are canceled. | `internal/cellstate.admits`, `internal/cellstate.index`, `internal/cellstate.Apply`, `internal/emission.timed`, `internal/emission.DecideErasure`, `internal/emission.CheckDelete`, `store/foundationdb.relyOnMark` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell`, `TestAReservationWaitsForADeletion`, `TestAReservationMeetsADeletion` |
| [ErasureCopies](protocol/ErasureCopies.qnt) | Several erasures overlap, and a restored Cell gets a copy of their ledger from any time. | `internal/emission.endErasure`, `internal/emission.compare` | `TestRestore` |
| [ErasureProgress](protocol/ErasureProgress.qnt) | What the status and the history show of one erasure with a ledger, which can also hold the slot for an operation on the contract. Requests repeat. The Cell goes back to a backup once, and a reconciliation stops after any step and runs again. It records an end that it brings about and no decision that others made. | `internal/emission.ReadOperations`, `internal/emission.recordErasure`, `internal/emission.endErasure`, `internal/emission.eraseAgain`, `internal/emission.abortAgain` | `celltest.checkErasurePlain`, `celltest.checkErasureAbort`, `celltest.checkErasureRebuild`, `celltest.checkRestoredErasures`, `TestTheStatusHasAnErasure` |
| [ErasureDependents](protocol/ErasureDependents.qnt) | An erasure makes every generation of a View void while an Action needs the public one for events of another stream. Writers that have read an open contract commit late. A second erasure can come before the rebuild, which can be aborted once or more. | `internal/emission.ReadyErasure`, `internal/emission.closeDependents`, `internal/emission.DecideErasure`, `internal/emission.openDependents`, `internal/emission.useless`, `internal/emission.endSwitch` | `TestMemoryCell`, `TestPostgresCell`, `TestFoundationDBCell` |
| [Checkpoint](protocol/Checkpoint.qnt) | A client of the event service saves its cursor after it handled an event, and restarts. | `subscriber.follow` | `TestASubscriberHandlesEachEventAndKeepsItsPlace`, `TestASubscriberNamingAShardTwiceReceivesItsEventsOnce` |
| [Cells](protocol/Cells.qnt) | Two FoundationDB databases bind their sources. Workers copy events to SQL before they acknowledge them. | `store/foundationdb.copyAndAdvance`, `store/foundationdb/internal/history.Save` | `TestCells`, `TestRecovery`, `TestSourceScope` |
| [Stamps](protocol/Stamps.qnt) | FoundationDB transactions commit decisions in groups, and a reader resumes between events of one transaction. | `store/foundationdb.commitPacket`, `store/foundationdb.commitStampedGroup`, `store/foundationdb.stampedPage` | `TestPacket`, `TestBlockPositions`, `TestPacketWidth`, `TestRecovery` |
| [Restore](protocol/Restore.qnt) | A database goes back to its first backup or a later one up to two times, or its epoch changes in place, also while it is isolated. Processes from before still write, acknowledge and wait, and are asked about what later ones issued. | `internal/restore.Begin`, `internal/logposition.EpochAt`, `internal/commandtoken.Verify`, `internal/cellatomic.Refusal`, `internal/celltail.Open`, `store/postgres.Isolate`, `store/postgres.fenceSQL`, `store/foundationdb.startEpoch`, `store/foundationdb.endEpoch`, `store/foundationdb.guard`, `store/foundationdb.auditIn` | `TestRestore`, `TestInterruptedIsolate`, `TestOldHintAfterRestore`, `TestAuditAfterRestore`, `TestEventIDsSurviveARestore` |
| [Queries](protocol/Queries.qnt) | Processes keep the events they read and query for later ones, while the database is restored up to two times. The log can then be shorter, as long or longer, with other events. | `store/postgres.inEpoch`, `store/postgres.readTx`, `store/foundationdb.read` | `TestRestore`, `TestEventIDsSurviveARestore` |
| [Holds](protocol/Holds.qnt) | Subscribers register, copy each other, lose their lanes and get resumed in a Cell that is restored up to two times. Its epoch also changes in place, while it is open or isolated. | `internal/cellstate.Snapshot`, `internal/restore.Pause`, `store/postgres.marked`, `store/postgres.StartSubscriber`, `store/postgres.PauseSubscriber`, `store/postgres.Isolate`, `store/postgres.subscribers`, `store/foundationdb.subscriberLanes`, `store/foundationdb.heldMarker`, `store/foundationdb.StartSubscriber`, `store/foundationdb.PauseSubscriber`, `store/foundationdb.isolating`, `store/foundationdb.holdSubscriber`, `store/foundationdb.subscribers` | `TestRestore`, `TestClearedLanesAfterRestore`, `TestSlowIsolate`, `TestEventIDsSurviveARestore` |
| [Generations](protocol/Generations.qnt) | A subscriber loses lanes or its marker several times, while the clock can go back. Pauses, handler versions and restores move the generation in which its failures count. | `store/postgres.mark`, `store/postgres.createLanes`, `store/postgres.StartSubscriber`, `store/foundationdb.mark`, `store/foundationdb.setControl`, `store/foundationdb.heldMarker`, `store/foundationdb.subscriberLanes`, `store/foundationdb.forgetDelivery` | `TestGenerations`, `TestClearedLaneForgetsItsFormerRange` |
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

[protocol/Applied](protocol/Applied.qnt) follows one command and one
generation that keeps its Cell and its epoch. It has no query period, which
`TestTheQueryPeriodEndsBeforeTheAnswer` covers. A transaction can rule out an
update only in the public generation and only before the update commits.
The model covers the race in the application database. It assumes permission
to omit, which [protocol/Reservations](protocol/Reservations.qnt) covers. Another
generation can take over once.
[protocol/Switches](protocol/Switches.qnt) checks that a switch ends in one way,
that both generations stand at the same cut when one becomes public, and that no
Action has an event left that needed the former one. The `looked` case counts an
event as handled before the Action acknowledged it, `forget` aborts after the
publication, and `guess` follows a publication that is not committed. With the
grants limited to the cut, a late worker can only repeat what both generations
have. The freeze in the application's database is a second barrier, which the
model does not need and a Go test covers. The model has one shard and no rebuild.
[design/Tokens](design/Tokens.qnt) gives the answer for each combination of
ranges, conversions and starting points.

For example, [protocol/Tokens](protocol/Tokens.qnt) checks the command's
whole range when a subscriber inherits parked work. The `leftover` and
`uncounted` cases leave stale data behind when an operator clears a
lane. Both let a wait succeed before the copy handles the whole command.
[protocol/Restore](protocol/Restore.qnt) checks event IDs, tokens and late
transactions after a restore. It assumes, as the
[procedure](../docs/OPERATIONS.md#restoring-an-earlier-state) requires, that
nothing writes between the restore and `Isolate` and that no epoch is used for
two restores. The `reuse` case shows what happens otherwise. In the `judge` case
an old process takes something new for something from before the restore.
[protocol/Queries](protocol/Queries.qnt) makes the same assumption and checks
that an old process never adds events of another history to those it kept. The
`tail` case shows that a longer log is no proof of the same history, and `apart`
that the epoch must be compared in the snapshot of the query.
[protocol/Holds](protocol/Holds.qnt) checks that no subscriber runs after a
restore before an operator resumes it, and that a resumed one goes on.
[protocol/Generations](protocol/Generations.qnt) checks that a failure of the
present counts and one from before a pause or a restore does not. It assumes that
the clock is ahead of any count of pauses, and a damaged marker is a lost one.
[protocol/Views](protocol/Views.qnt) checks that no query answers with an event
that a restore removed and that the tables of an earlier epoch are final once the
application's database has a later one. The `early` case asks the Cell before the
read instead of after it, and `running` does not wait for open transactions. The
model does not say that old tables stay unchanged before the database has the new
epoch, because they do not. The reason in an error and the lost connection to a
Cell are only in the Go tests.
None of the five covers an `Isolate` that stops between two subscribers,
a marker that is damaged and not lost, polls that answer from memory, revoked grants, the epoch in HTTP
requests, the query period of tokens, held schedules, the version of a
FoundationDB cluster, the order in which PostgreSQL transactions lock tables, a
restore between two attempts of a deletion or the checks that compare a database
with its recorded ends when it opens. Only Go tests cover those:
`TestInterruptedIsolate`, `TestWritersLockInOneOrder`,
`TestARestoreRefusesARetriedDeletion`, `TestARestoreWaitsForALockedDeletion`,
`TestIsolateWithDamagedControl`, `TestIsolateWithADamagedMarker`,
`TestRestoreWakesPolls`, `TestStalePollOfALeasedShard`, `TestStaleSweep`,
`TestRestore`, `TestRequestsWithoutAnEpoch`, `TestRequestsWithSeveralEpochs`,
`TestTokenExpiry`, `TestRestoreToAnOlderCluster` and
`TestOpenRefusesAMixedRestore`.
[protocol/Halts](protocol/Halts.qnt) checks ownership during audit, lane
repair and loss of a registration. It also checks that a change of the
emission contract reports a lost registration as damage, and one that commits
while it reads as neither lost nor damaged.
[protocol/Deletion](protocol/Deletion.qnt) covers the check of a deletion on
FoundationDB, not its cleanup. Its `look` and `mark` cases and `unseen`,
`closing` and `deciding` of Erasures are about commands that only read the stream.
The mark is the head of the stream on FoundationDB and the rows of
`urdr_deletions` on PostgreSQL. Its `back` case shows that the check relies on
lanes that never move back, and `retry` that a retry has to conflict with the
removal of its entry. PostgreSQL and memory serialize the check with the
workers. A restore refuses the rest of a deletion, which only
`TestARestoreStopsADeletion` and `TestRestore` cover.
[protocol/Erasures](protocol/Erasures.qnt) takes the decision as one step that
sees every reader and command, which each Cell has to provide. Without the
closure before it the erasure stays correct, but a busy stream could hold it back
forever. The model has no failed or ignored readers, which Deletion covers.
[protocol/ErasureLedger](protocol/ErasureLedger.qnt) gives the operator both
answers for an erasure whose end nobody recorded, which are safe only because
nothing is erased from a View before. It has one operation and takes the ledger
as one that never goes back.
[protocol/Emission](protocol/Emission.qnt) checks that no writer crosses
the cut of a contract change and that nothing changes after an audit stop.
It rebuilds the claims in one step. [protocol/Pages](protocol/Pages.qnt)
shows that the pages have the same result when streams are deleted between
them. [protocol/Handover](protocol/Handover.qnt) checks that a group has one
owner while an operation gives it to another release, that nothing of a former
grant gets into the Cell after the fence, that a split loses no parked stream
between its pages, and that the former owner finishes its sends and omissions
first. It has one worker, and its events before the cut are one that only the
former owner can handle.
[protocol/Dependencies](protocol/Dependencies.qnt) checks that a View always
knows who waits for it. In the `early` case the former group stops being a
dependent when the operation begins, and in `keep` one that waits no longer
holds the View back.
[design/Handoff](design/Handoff.qnt) adds steps and dependencies.
[protocol/Lanes](protocol/Lanes.qnt) checks that a change activates only if
the progress it relied on still holds at the commit, that deliveries which go
well never make it run again, and that a count of parked streams that are gone
never holds it back.
[protocol/Epochs](protocol/Epochs.qnt) checks that no state or work from
before a restore gets into the restored Cell, also when a handler from before
it uses an App that was opened later. It starts after `Isolate`, which
[protocol/Restore](protocol/Restore.qnt) covers. The models use small bounds and
assume atomic store operations. The Go tests exercise the adapters.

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
| Can an old timer fire? | [TimerOrder](induction/TimerOrder.qnt) orders declarations for one name. [Timers](design/Timers.qnt) models two owners and assumes old attempts are fenced after restore. [protocol/Timers](protocol/Timers.qnt) follows the attempts of one firing. [TimerLedger](protocol/TimerLedger.qnt) restores twice and assumes that the ledger keeps what it confirmed. |
| Does a due timer wait for a process that cannot run it? | [TimerQueue](design/TimerQueue.qnt) runs the schedulers of two releases on one shard, behind a shard that can fail for good or get such commands all the time. It adds none on the shard itself. `TestADueCommandWaitsForAReleaseThatCanRunIt`, `TestAFailedShardLeavesTheTimersOfOthersAlone` and `TestForeignCommandsLeaveOtherTimersAlone` run the real ones. |
| Can a View change while an Action depends on it? | [Dependency](design/Dependency.qnt) races two administrators. [Cutover](design/Cutover.qnt) covers two generations on one shard. A consistent cut across many shards needs separate testing. |
| Is it safe to reopen? | [Erase](design/Erase.qnt) drains one participating database. [Rebuild](design/Rebuild.qnt) assumes independent evidence for a new View. [AuditRecovery](design/AuditRecovery.qnt) checks two pages and two lanes. Backup completeness and application data validation are outside the models. |

Two models check that something eventually happens.
[OneSlot](design/OneSlot.qnt) checks eventual acknowledgement. It
assumes both databases recover and stay available, the dependency is
valid, and the View and Action each keep getting turns.
[TimerQueue](design/TimerQueue.qnt) checks that a due command eventually runs if
a release that can run it does. It assumes that every running scheduler keeps
getting turns. Each `initStuck…` must produce a cycle that violates the property
of its model.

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
