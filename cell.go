package urdr

import (
	"context"
	"io"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Cell owns one event log, its command outcomes and subscriber progress.
// All methods support concurrent use.
type Cell interface {
	io.Closer
	// Identity names the log that this Cell owns. The source never changes. A
	// restore of the database starts a new epoch.
	Identity(context.Context, *v.IdentityRequest) (*v.IdentityResponse, error)
	ReadHistory(context.Context, *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error)
	ReadStreamPage(context.Context, *v.ReadStreamPageRequest) (*v.ReadStreamPageResponse, error)
	LookupDecision(context.Context, *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error)
	CommitDecision(context.Context, *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error)
	RenewGrant(context.Context, *v.RenewGrantRequest) (*v.RenewGrantResponse, error)
	// ReleaseGrant returns a grant without advancing or counting a failed event.
	ReleaseGrant(context.Context, *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error)
	Ack(context.Context, *v.AckRequest) (*v.AckResponse, error)
	// Passed tells how far a subscriber is with everything one command wrote.
	// It refuses a token that this database did not issue, that names a deleted
	// stream or that is from before the database was restored.
	Passed(context.Context, *v.PassedRequest) (*v.PassedResponse, error)
	// PassedEvent tells whether a subscriber is done with one event, or whether
	// the event was deleted before its checkpoint.
	PassedEvent(context.Context, *v.PassedEventRequest) (*v.PassedEventResponse, error)
	CaptureReplay(context.Context, *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error)
	ReadReplay(context.Context, *v.ReadReplayRequest) (*v.ReadReplayResponse, error)
	// Check verifies connectivity, health and the binding to the original source and epoch.
	Check(context.Context) error
	// SubscriberProgress reads the progress of all named subscribers at one
	// time, in the order of the names.
	SubscriberProgress(context.Context, []string) ([]Progress, error)
	CellSetup
	CellSubscribers
	CellInspect
	CellState
	CellAtomic
	CellEmission
}

// CellSetup initializes storage and interprets event positions, which are
// opaque to applications. Only Migrate may perform I/O.
//
// A position is an encoded store.Position. A storage gives the events of a
// shard keys that increase byte by byte in the order of the log. The keys need
// not have one length or follow each other without gaps. store.MaxKey limits
// their length.
type CellSetup interface {
	Migrate(context.Context) error
	// Shards returns the number of shards, from 1 to store.MaxShards.
	Shards() int
	// Epoch names the history of the log since its last restore from a backup.
	// The position of a new event has it. It has no order.
	Epoch() string
	// ShardOf returns the shard of a position. It refuses one that is
	// damaged, of another source, on a shard the log does not have, or of an
	// event that a restore removed. Whether the key is one the storage issued
	// is checked where the position is used.
	ShardOf(position string) (int, error)
	// ComparePositions returns -1, 0 or 1 for positions on the same shard.
	// Unrelated or invalid positions return ok=false.
	ComparePositions(a, b string) (cmp int, ok bool)
	// PositionInfo describes the log, its shards and its epochs.
	PositionInfo() *v.PositionInfo
}

// CellSubscribers registers subscribers, controls new grants and keeps the
// failed and skipped events.
type CellSubscribers interface {
	// PullDelivery reads worker state in the transaction issuing the grant.
	PullDelivery(context.Context, *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error)
	StartSubscriber(context.Context, *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error)
	PauseSubscriber(context.Context, *v.PauseSubscriberRequest) (*v.PauseSubscriberResponse, error)
	// SetHandlerVersion moves a subscriber to any handler version, including
	// an older one after a rollback. StartSubscriber only raises it.
	SetHandlerVersion(context.Context, *v.SetHandlerVersionRequest) (*v.SetHandlerVersionResponse, error)
	// ReadFailure returns an event the subscriber fails on, for the status.
	ReadFailure(context.Context, *v.ReadFailureRequest) (*v.ReadFailureResponse, error)
	// ListParked pages through the parked streams of every shard.
	ListParked(context.Context, *v.ListParkedRequest) (*v.ListParkedResponse, error)
	// SkipFailure gives up on a failed event, for an operator or for a worker
	// that has retried it long enough. In one transaction it marks the event,
	// records the request and makes the shard or the parked stream due. The next
	// grant that holds the event lists it as skipped. The call also succeeds,
	// without another record, when someone else skips the event at the same
	// time. FailedPrecondition when the subscriber is paused or does not fail on
	// the event.
	SkipFailure(context.Context, *v.SkipFailureRequest) (*v.SkipFailureResponse, error)
}

// CellInspect reads events, stream heads and activity for operators. External
// event consumers use audited replay.
type CellInspect interface {
	ReadEvent(context.Context, *v.ReadEventRequest) (*v.ReadEventResponse, error)
	ReadLatest(context.Context, *v.ReadLatestRequest) (*v.ReadLatestResponse, error)
	ListStreams(context.Context, *v.Inspection_ListStreamsRequest) (*v.Inspection_ListStreamsResponse, error)
	ReadActivity(context.Context, *v.ReadActivityRequest) (*v.ReadActivityResponse, error)
	// ReadAudit also answers while the audit is missing, has expired or stopped
	// the Cell.
	ReadAudit(context.Context, *v.ReadAuditRequest) (*v.ReadAuditResponse, error)
}

// CellAtomic writes one or two streams and their unique claims together. The
// first stream owns the outcome, including the versions of both streams.
type CellAtomic interface {
	DeleteStream(context.Context, *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error)
	CommitAtomic(context.Context, *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error)
	LookupAtomic(context.Context, *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error)
	LookupUnique(context.Context, *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error)
	// SweepUnique removes at most one page of invalidated claims.
	SweepUnique(context.Context, *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error)
	// ListRows returns a page of a list in the order of their sort values and stream
	// IDs. It has every command that returned before the call.
	ListRows(context.Context, *v.ListRowsRequest) (*v.ListRowsResponse, error)
}

// CellEmission controls which events writers may store. The Cell checks every
// decision against the active contract in the transaction that commits it. Each
// change of what writers may do makes a new contract version.
//
// A change of a contract that has events is an operation: Begin closes the
// affected events and finds the end of every shard, and Activate or Abort opens
// them again. The Cell runs one operation at a time.
//
// An operation can also hand the work of Views and Actions over to other
// contracts and owners. FreezeGroups then ends the grants of the former owners,
// MoveGroups checks and copies what they leave, and Activate installs the new
// owners together with the contract.
type CellEmission interface {
	// ReadEmission returns the active contract with the source and its epoch.
	ReadEmission(context.Context, *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error)
	// ExtendEmission adds the declared stream types, event cases and required
	// processing that no stored event can contradict. It leaves out the rest,
	// which needs an operation, and returns the contract that is then active.
	ExtendEmission(context.Context, *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error)
	// BeginEmissionChange closes the events that the change affects. The other
	// events of the Cell stay open. Repeating a call returns the operation.
	BeginEmissionChange(context.Context, *v.BeginEmissionChangeRequest) (*v.BeginEmissionChangeResponse, error)
	// RebuildClaims records one page of the claims that the new rules make for
	// stored events. AlreadyExists when two streams claim one value.
	RebuildClaims(context.Context, *v.RebuildClaimsRequest) (*v.RebuildClaimsResponse, error)
	// StoreRows stores rows of a list that no command has made, unless a newer one
	// is there. The row of a stream that has another version by now stays
	// outdated. All can stay so while commands change many of the streams. A
	// command never waits for rows to be made. On PostgreSQL one on
	// the same stream waits for this transaction.
	StoreRows(context.Context, *v.StoreRowsRequest) (*v.StoreRowsResponse, error)
	// CheckRows compares rows with the stored ones. The processes of a release go
	// through a list together, a page at a time. Unavailable for a page while the
	// list does not have the rows of all stored events.
	CheckRows(context.Context, *v.CheckRowsRequest) (*v.CheckRowsResponse, error)
	// RetireLists records that the caller uses its lists. It forgets the others of
	// the same stream types that nobody has used for some time. A release that
	// still has one registers it again and makes its rows from the events.
	RetireLists(context.Context, *v.RetireListsRequest) (*v.RetireListsResponse, error)
	// RecordProcess says that a process is there and what its release knows. A process
	// calls it before its first commit and then at least every 15 seconds. The Cell
	// forgets one that has not done so for a minute, by the Cell's clock.
	RecordProcess(context.Context, *v.RecordProcessRequest) (*v.RecordProcessResponse, error)
	// ListProcesses returns the processes that are there.
	ListProcesses(context.Context, *v.ListProcessesRequest) (*v.ListProcessesResponse, error)
	// FreezeGroups stops new grants and renewals of the groups that the operation
	// changes, and then ends their grants. FailedPrecondition while one of them
	// has work to finish, an effect without a known outcome or a grant that has
	// not expired: call it again. The operation goes back to CLOSED, and the
	// groups go on, when their last worker left something to finish.
	FreezeGroups(context.Context, *v.FreezeGroupsRequest) (*v.FreezeGroupsResponse, error)
	// MoveGroups copies one page of what the frozen groups have parked and skipped
	// to those that split off.
	MoveGroups(context.Context, *v.MoveGroupsRequest) (*v.MoveGroupsResponse, error)
	// ActivateEmission makes the new contract the active one and opens its events.
	// FailedPrecondition while an owner still has events before the change.
	ActivateEmission(context.Context, *v.ActivateEmissionRequest) (*v.ActivateEmissionResponse, error)
	// AbortEmission opens the events again under the former contract.
	AbortEmission(context.Context, *v.AbortEmissionRequest) (*v.AbortEmissionResponse, error)

	// The next calls move the public generation of a tracked View. A switch is
	// an operation like a change of the contract, so only one of either runs at a
	// time. The application's database decides whether the new generation becomes
	// public. The caller reads that decision before it calls Activate or Abort.

	// ReadView returns which generation of a View the Cell lets become public,
	// and what depends on it.
	ReadView(context.Context, *v.ReadViewRequest) (*v.ReadViewResponse, error)
	// BeginViewSwitch closes the events of the Actions that need the public
	// generation, and stops both generations at one position on every shard.
	// Repeating a call returns the operation.
	BeginViewSwitch(context.Context, *v.BeginViewSwitchRequest) (*v.BeginViewSwitchResponse, error)
	// PrepareViewSwitch records that everything up to the cut is done.
	// FailedPrecondition while a generation or an Action still has work.
	PrepareViewSwitch(context.Context, *v.PrepareViewSwitchRequest) (*v.PrepareViewSwitchResponse, error)
	// ActivateViewSwitch follows a committed publication. The Actions depend on
	// the new generation from then on, and all work goes on.
	ActivateViewSwitch(context.Context, *v.ActivateViewSwitchRequest) (*v.ActivateViewSwitchResponse, error)
	// AbortViewSwitch follows a committed abort. All work goes on as before.
	AbortViewSwitch(context.Context, *v.AbortViewSwitchRequest) (*v.AbortViewSwitchResponse, error)
	// RetireView ends a generation for good. FailedPrecondition for the one that
	// the Actions depend on.
	RetireView(context.Context, *v.RetireViewRequest) (*v.RetireViewResponse, error)

	// ReadOperations returns the operations that began and have not ended.
	ReadOperations(context.Context, *v.ReadOperationsRequest) (*v.ReadOperationsResponse, error)

	// ReserveOmission keeps switches and new dependencies of a View out while an
	// operator rules out one of its updates. FailedPrecondition while a switch
	// runs, for a generation that is not the serving one, and while an Action
	// that depends on the View is not done with the event. A repeated call
	// returns the reservation as it is, also after its end, and never makes
	// another one.
	ReserveOmission(context.Context, *v.ReserveOmissionRequest) (*v.ReserveOmissionResponse, error)
	// ReleaseOmission ends the reservation as completed or aborted. Repeating the
	// same end succeeds.
	ReleaseOmission(context.Context, *v.ReleaseOmissionRequest) (*v.ReleaseOmissionResponse, error)
}

// CellState stores versioned steps, timers and operator state, one shard per
// call.
type CellState interface {
	GetState(context.Context, *v.GetStateRequest) (*v.GetStateResponse, error)
	ScanState(context.Context, *v.ScanStateRequest) (*v.ScanStateResponse, error)
	ApplyState(context.Context, *v.ApplyStateRequest) (*v.ApplyStateResponse, error)
	// ApplyDelivery changes the steps of an event that a Reactor handles, in the
	// transaction that checks its grant. FailedPrecondition once the grant is not
	// valid any more, and Aborted when an entry has another version, as for
	// ApplyState. RecordEffect records the steps of an Action.
	ApplyDelivery(context.Context, *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error)
	// RecordEffect orders a tracked send and its outcome against revocation of the grant.
	RecordEffect(context.Context, *v.RecordEffectRequest) (*v.RecordEffectResponse, error)
	// ReconcileEffect records what the destination decided about an unresolved send of a paused
	// subscriber. It starts no attempt, acknowledges nothing and replaces no
	// decision.
	ReconcileEffect(context.Context, *v.ReconcileEffectRequest) (*v.ReconcileEffectResponse, error)
	// ChangeTimer changes one timer, its due index and the record of the change together.
	// ApplyState refuses these entries.
	ChangeTimer(context.Context, *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error)
}

// AnyVersion permits an unconditional state write.
const AnyVersion int64 = -1
