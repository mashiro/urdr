package ops

import (
	"context"
	"errors"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/operator"
)

// Status summarizes the lag, failures, pauses, and overdue schedules of an App.
type Status struct {
	// Groups are the Views, Actions and relays of the App.
	Groups []urdr.Progress
	// Overdue counts the scheduled commands that are due and have not run.
	Overdue int
	Audit   Audit
	// Operations are the ones on the deployment that began and have not ended,
	// the oldest first. One whose process stopped stays here until someone
	// completes or aborts it.
	Operations []Operation
	// Ledgers are the ones outside of every backup that the Cell requires.
	Ledgers []Ledger
}

// LedgerKind tells what a ledger has evidence of.
type LedgerKind string

const (
	LedgerTimers LedgerKind = "timers" // RecordTimers
	LedgerWork   LedgerKind = "work"   // RecordWork
	LedgerSkips  LedgerKind = "skips"  // RecordSkips or AllowOmissions
)

// LedgerState tells whether this process can use a ledger.
type LedgerState string

const (
	// LedgerRequired means that this process does not use the ledger or cannot
	// ask who it is.
	LedgerRequired LedgerState = "required"
	// LedgerReady means that the ledger answers and is the required one. It does
	// not tell that every record is there.
	LedgerReady LedgerState = "ready"
	// LedgerUnavailable means that the ledger does not answer. Work that needs it
	// fails.
	LedgerUnavailable LedgerState = "unavailable"
	// LedgerOther means that this process has another ledger than the Cell
	// requires, for example an empty directory in its place. Never go on with it.
	LedgerOther LedgerState = "other"
	// LedgerPartial means that not every shard requires the ledger yet. Run
	// App.Migrate to the end.
	LedgerPartial LedgerState = "partial"
)

// Ledger is a ledger that the Cell requires.
type Ledger struct {
	Kind  LedgerKind
	State LedgerState
	// ID is the identity that the Cell requires.
	ID string
	// Groups are the Actions and View generations that use it. LedgerTimers has
	// none.
	Groups []string
}

// AuditState tells whether the log audit of a Cell lets it deliver events.
type AuditState string

const (
	// AuditNotRequired is the state of a storage that needs no audit.
	AuditNotRequired AuditState = "not_required"
	// AuditPending means that none has succeeded since the Cell was created or
	// restored.
	AuditPending AuditState = "pending"
	AuditFresh   AuditState = "fresh"
	// AuditStale means that the last success has expired. Delivery waits for
	// another one.
	AuditStale AuditState = "stale"
	// AuditDamaged means that an audit found damage. The Cell stops until it is
	// restored.
	AuditDamaged AuditState = "damaged"
)

// Audit is the log audit of a Cell. One damaged shard of a group shows in
// Progress.Stopped instead.
type Audit struct {
	State AuditState
	// SucceededAt is when the last success was published, and ExpiresAt until
	// when it lets the Cell deliver, by the clock of the process that ran it.
	// Both are zero when there is none and for AuditDamaged.
	SucceededAt, ExpiresAt time.Time
}

// OperationKind is the kind of an operation on the deployment.
type OperationKind string

const (
	OperationEmissionChange OperationKind = "emission_change"
	OperationViewSwitch     OperationKind = "view_switch"
	OperationViewOmission   OperationKind = "view_omission"
	// OperationGroupHandover is an emission change with WithReplace or WithSplit.
	OperationGroupHandover OperationKind = "group_handover"
	// OperationStreamErasure is one of BeginErasure.
	OperationStreamErasure OperationKind = "stream_erasure"
)

// OperationStage is how far an operation has got.
type OperationStage string

const (
	// StageClosing has closed the affected events. The cut is not known yet.
	StageClosing OperationStage = "closing"
	// StageCut knows the cut. Groups finish the work before it.
	StageCut OperationStage = "cut"
	// StagePrepared lets the application publish the new generation.
	StagePrepared OperationStage = "prepared"
	// StageReserved is the stage of an omission whose effect may have been
	// committed.
	StageReserved OperationStage = "reserved"
	// StageFreezing gives the groups of a handover no new events. A worker can
	// finish what it has.
	StageFreezing OperationStage = "freezing"
	// StageFrozen has stopped the workers of the groups, and copies what the
	// groups that split off need.
	StageFrozen OperationStage = "frozen"
	// StageMoved has copied everything. The groups stand still until the
	// operation ends.
	StageMoved OperationStage = "moved"
	// StagePreparing has closed the stream of an erasure and waits for its
	// subscribers and Views. The erasure can still be aborted.
	StagePreparing OperationStage = "preparing"
	// StageAborting has ruled out the erasure. The stream is still closed.
	StageAborting OperationStage = "aborting"
	// StageDecided cannot abort the erasure any more. Something is not erased
	// yet.
	StageDecided OperationStage = "decided"
)

// Operation is an operation on the deployment that has several stages.
type Operation struct {
	Kind  OperationKind
	ID    string
	Stage OperationStage
	// Number is the one of a change or a switch.
	Number uint64
	// View is the one of a switch or an omission.
	View    string
	BegunAt time.Time
	// Groups are the ones of a handover: each one that changes, and then those
	// that split off it.
	Groups []string
	// StreamType and StreamID name the stream of an erasure.
	StreamType, StreamID string
}

// ReadStatus reads aggregate progress across all shards from storage, and what
// the Cell itself is waiting for.
func ReadStatus(ctx context.Context, app *urdr.App) (Status, error) {
	st, err := operator.Of[operator.App](app).ReadStatus(ctx)
	if err != nil {
		return Status{}, err
	}
	out := Status{Groups: progresses(st.Reactors), Overdue: st.Overdue, Audit: auditOf(st.Audit)}
	for _, op := range st.Operations {
		out.Operations = append(out.Operations, Operation{
			Kind: OperationKind(adminsvc.EnumName(op.GetKind(), "KIND_")), ID: op.GetId(), Stage: OperationStage(adminsvc.EnumName(op.GetStage(), "STAGE_")),
			Number: op.GetNumber(), View: op.GetView(), BegunAt: op.GetBegunAt().AsTime(), Groups: op.GetGroups(),
			StreamType: op.GetStreamType(), StreamID: op.GetStreamId(),
		})
	}
	for _, l := range st.Ledgers {
		out.Ledgers = append(out.Ledgers, Ledger{Kind: LedgerKind(adminsvc.EnumName(l.GetKind(), "KIND_")), State: LedgerState(adminsvc.EnumName(l.GetState(), "STATE_")), ID: l.GetId(), Groups: l.GetReactors()})
	}
	return out, nil
}

func progresses(ps []adminsvc.Progress) []urdr.Progress {
	out := make([]urdr.Progress, len(ps))
	for i, p := range ps {
		out[i] = urdr.Progress{
			Source:         p.Source,
			Name:           p.Name,
			TotalEvents:    p.TotalEvents,
			Behind:         p.Behind,
			Lag:            p.Lag,
			Parked:         p.Parked,
			Paused:         p.Paused,
			HandlerVersion: p.HandlerVersion,
			Outstanding:    urdr.Outstanding(p.Standing),
		}
		if f := p.Failure; f.Name != "" {
			out[i].Err = errors.New(f.Error)
			out[i].Failing = p.Failing
			out[i].Since = f.Since
			out[i].UpdatedAt = f.UpdatedAt
			out[i].Stopped = f.Stopped
		}
	}
	return out
}

func auditOf(m *v.AuditStatus) Audit {
	out := Audit{State: AuditState(adminsvc.EnumName(m.GetState(), "STATE_"))}
	if m.HasSucceededAt() {
		out.SucceededAt = m.GetSucceededAt().AsTime()
	}
	if m.HasExpiresAt() {
		out.ExpiresAt = m.GetExpiresAt().AsTime()
	}
	return out
}
