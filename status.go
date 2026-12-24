package urdr

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
)

// Status summarizes the lag, failures, pauses, and overdue schedules of an App.
type Status struct {
	// Reactors holds relays too.
	Reactors []Progress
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
	LedgerWork   LedgerKind = "work"   // Action.RecordWork
	LedgerSkips  LedgerKind = "skips"  // Action.RecordSkips or TrackedView.AllowOmissions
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
	// Migrate to the end.
	LedgerPartial LedgerState = "partial"
)

// Ledger is a ledger that the Cell requires.
type Ledger struct {
	Kind  LedgerKind
	State LedgerState
	// ID is the identity that the Cell requires.
	ID string
	// Reactors are the Actions and View generations that use it. LedgerTimers has none.
	Reactors []string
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

// Audit is the log audit of a Cell. One damaged shard of a reactor shows in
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
	// OperationStreamErasure is one of Stream.BeginErasure.
	OperationStreamErasure OperationKind = "stream_erasure"
)

// OperationStage is how far an operation has got.
type OperationStage string

const (
	// StageClosing has closed the affected events. The cut is not known yet.
	StageClosing OperationStage = "closing"
	// StageCut knows the cut. Reactors finish the work before it.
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
	// StageDecided cannot abort the erasure any more. Something is not erased yet.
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

// Progress summarizes a reactor or relay across all shards.
type Progress struct {
	Source string // Database identity for cluster progress.
	Name   string
	// TotalEvents is how many events are stored, and Behind how many of them
	// the reactor has not passed. Lag is the age of the oldest of those.
	TotalEvents uint64
	Behind      uint64
	Lag         time.Duration
	// Parked is how many streams wait for a failed event of theirs to be
	// retried (WithMaxParked). Their events count in Behind and Lag.
	Parked int
	// Err is the error it is retrying, on the event at the position Failing,
	// since Since and last recorded at UpdatedAt. All are zero when it runs
	// fine.
	Err       error
	Failing   string
	Since     time.Time
	UpdatedAt time.Time
	// Stopped tells that a shard gets no more events until an operator acts, for
	// example because its position is damaged.
	Stopped bool
	Paused  bool
	// HandlerVersion is the version that receives events (WithHandlerVersion).
	HandlerVersion uint64
	Outstanding
}

// Outstanding tells what a reactor has not resolved, across all shards. The
// times are zero when there is nothing.
type Outstanding struct {
	// Oldest is the position of the oldest event that is not resolved: one that
	// the reactor has not passed, or one that waits in a parked stream. It was
	// stored at OldestAt. Lag is its age.
	Oldest   string
	OldestAt time.Time
	// FullShards have as many parked streams as WithMaxParked allows, so the
	// next failure stops the shard. The first of them has since FullSince.
	FullShards int
	FullSince  time.Time
	// Waiting is how many events wait for a View and did not fail.
	Waiting      int
	WaitingSince time.Time
	// UnknownSends is how many tracked sends have no recorded decision. That
	// includes the ones on their way. UnknownSince is when the first of them
	// began, or one before it for the same event.
	UnknownSends uint64
	UnknownSince time.Time
	// OperatorSkips is how many events an operator skipped and an
	// acknowledgement has passed. A skip that has not taken effect, one after
	// WithGiveUpAfter and an update that turned out to be applied do not count.
	OperatorSkips uint64
	// Frozen tells that a handover keeps the reactor from new events until the
	// operation ends (Status.Operations).
	Frozen bool
}

// Status reads aggregate progress across all shards from storage, and what the
// Cell itself is waiting for.
func (a *App) Status(ctx context.Context) (Status, error) {
	st, err := a.readStatus(ctx)
	if err != nil {
		return Status{}, err
	}
	out := Status{Reactors: progresses(st.Reactors), Overdue: st.Overdue, Audit: auditOf(st.Audit)}
	for _, op := range st.Operations {
		out.Operations = append(out.Operations, Operation{
			Kind: operationKind(op), ID: op.GetId(), Stage: operationStage(op),
			Number: op.GetNumber(), View: op.GetView(), BegunAt: op.GetBegunAt().AsTime(), Groups: op.GetGroups(),
			StreamType: op.GetStreamType(), StreamID: op.GetStreamId(),
		})
	}
	for _, l := range st.Ledgers {
		out.Ledgers = append(out.Ledgers, Ledger{Kind: ledgerKind(l), State: ledgerState(l), ID: l.GetId(), Reactors: l.GetReactors()})
	}
	return out, nil
}

// workLedger returns how to ask the ledger that this process uses for a reactor.
func (a *App) skipLedger(name string) adminsvc.LedgerIdentity {
	if r := a.reactor(name); r != nil {
		return r.skipIdentity
	}
	return nil
}

func (a *App) workLedger(name string) adminsvc.LedgerIdentity {
	if r := a.reactor(name); r != nil && r.workLedger != nil {
		return r.workLedger.Identity
	}
	return nil
}

func ledgerKind(l *v.LedgerStatus) LedgerKind {
	return LedgerKind(adminsvc.EnumName(l.GetKind(), "KIND_"))
}

func ledgerState(l *v.LedgerStatus) LedgerState {
	return LedgerState(adminsvc.EnumName(l.GetState(), "STATE_"))
}

func (a *App) readStatus(ctx context.Context) (adminsvc.Status, error) {
	st, err := adminsvc.ReadCellStatus(ctx, a.cell, &a.ledgers, func() ([]adminsvc.Progress, error) {
		return a.cellProgress(ctx)
	})
	if err != nil {
		return adminsvc.Status{}, undecided(err)
	}
	return st, nil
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

func operationKind(op *v.RunningOperation) OperationKind {
	return OperationKind(adminsvc.EnumName(op.GetKind(), "KIND_"))
}

func operationStage(op *v.RunningOperation) OperationStage {
	return OperationStage(adminsvc.EnumName(op.GetStage(), "STAGE_"))
}

func (a *App) sortedReactors() []string {
	reactors := make([]string, len(a.reactors))
	for i, r := range a.reactors {
		reactors[i] = r.name
	}
	slices.Sort(reactors)
	return reactors
}

func (a *App) cellProgress(ctx context.Context) ([]adminsvc.Progress, error) {
	ps, err := a.cell.SubscriberProgress(ctx, a.sortedReactors())
	if err != nil {
		return nil, err
	}
	out := make([]adminsvc.Progress, len(ps))
	for i, p := range ps {
		out[i] = adminsvc.Progress{Source: p.Source, Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: p.Lag, Paused: p.Paused, Parked: p.Parked, HandlerVersion: p.HandlerVersion, Standing: cellstate.Standing(p.Outstanding)}
		if p.Stopped {
			out[i].Halt(p.Err)
		}
	}
	return out, nil
}

func progresses(ps []adminsvc.Progress) []Progress {
	out := make([]Progress, len(ps))
	for i, p := range ps {
		out[i] = Progress{
			Source:         p.Source,
			Name:           p.Name,
			TotalEvents:    p.TotalEvents,
			Behind:         p.Behind,
			Lag:            p.Lag,
			Parked:         p.Parked,
			Paused:         p.Paused,
			HandlerVersion: p.HandlerVersion,
			Outstanding:    Outstanding(p.Standing),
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

// Check asks the Cell to check the binding and health of the database.
// The Cell checks the source and epoch in the same operation so Close cannot
// release the connection between a health check and a second identity read.
func (a *App) Check(ctx context.Context) error {
	return undecided(a.cell.Check(ctx))
}

type localFollower struct{ source, name string }

func (a *App) failingHere() map[localFollower]bool {
	here := map[localFollower]bool{}
	for _, r := range a.reactors {
		r.mu.Lock()
		for k := range r.errs {
			here[localFollower{k.source, r.name}] = true
		}
		// Run left it out before it could learn the source of an event.
		if r.refused != nil {
			here[localFollower{"", r.name}] = true
		}
		r.mu.Unlock()
	}
	return here
}

const statusTimeout = 5 * time.Second

func (a *App) observeStatus(meter metric.Meter) {
	var all []metric.Observable
	count := func(name, description string) metric.Int64ObservableGauge {
		g, _ := meter.Int64ObservableGauge(name, metric.WithDescription(description))
		all = append(all, g)
		return g
	}
	seconds := func(name, description string) metric.Float64ObservableGauge {
		g, _ := meter.Float64ObservableGauge(name, metric.WithUnit("s"), metric.WithDescription(description))
		all = append(all, g)
		return g
	}
	behind := count("urdr.lag.events", "Events a reactor has not passed yet.")
	lag := seconds("urdr.lag", "How long ago the oldest unread event was stored.")
	stopped := count("urdr.stopped", "1 when the Cell stopped a reactor on a shard, or when it is failing or refused in this process.")
	parked := count("urdr.parked", "Streams that wait for a failed event of theirs.")
	full := count("urdr.parked.full", "Shards with as many parked streams as the reactor allows.")
	fullFor := seconds("urdr.parked.full.duration", "How long the first of these shards has been full.")
	waiting := count("urdr.waiting", "Events that wait for a View and did not fail.")
	waitingFor := seconds("urdr.waiting.duration", "How long the first of these events has waited.")
	unknown := count("urdr.sends.unknown", "Tracked sends without a recorded decision, with those on their way.")
	unknownFor := seconds("urdr.sends.unknown.duration", "How long ago the first of these sends began.")
	paused := count("urdr.paused", "1 when a reactor is paused.")
	overdue := count("urdr.scheduled.overdue", "Ready timers on the latest pages polled by this scheduler.")
	audit := count("urdr.audit", "1 for the state of the log audit, on a storage that needs one.")
	auditAge := seconds("urdr.audit.age", "How long ago the log audit last succeeded.")
	operations := count("urdr.operations", "Operations on the deployment that have not ended.")
	operationsFor := seconds("urdr.operations.duration", "How long ago the oldest of these operations began.")
	frozen := count("urdr.frozen", "1 when a handover keeps a reactor from new events.")
	ledgers := count("urdr.ledger", "Ledgers outside of the backup that the Cell requires, by what this process finds.")
	skips, _ := meter.Int64ObservableCounter("urdr.operator.skips",
		metric.WithDescription("Events that an operator skipped and an acknowledgement has passed."))
	all = append(all, skips)

	observeCell := func(ctx context.Context, o metric.Observer) error {
		res, err := a.cell.ReadAudit(ctx, &v.ReadAuditRequest{})
		if err != nil {
			return err
		}
		now := auditOf(res.GetAudit())
		if now.State != AuditNotRequired {
			for _, state := range []AuditState{AuditPending, AuditFresh, AuditStale, AuditDamaged} {
				o.ObserveInt64(audit, flag(state == now.State), metric.WithAttributes(attribute.String("urdr.audit.state", string(state))))
			}
			if !now.SucceededAt.IsZero() {
				o.ObserveFloat64(auditAge, sinceSeconds(now.SucceededAt))
			}
		}
		running, err := adminsvc.Operations(ctx, a.cell)
		if err != nil {
			return err
		}
		type group struct {
			kind  OperationKind
			stage OperationStage
		}
		counts, oldest := map[group]int64{}, map[group]time.Time{}
		for _, op := range running {
			g := group{operationKind(op), operationStage(op)}
			if counts[g]++; counts[g] == 1 { // The oldest comes first.
				oldest[g] = op.GetBegunAt().AsTime()
			}
		}
		for g, n := range counts {
			attrs := metric.WithAttributes(attribute.String("urdr.operation.kind", string(g.kind)), attribute.String("urdr.operation.stage", string(g.stage)))
			o.ObserveInt64(operations, n, attrs)
			o.ObserveFloat64(operationsFor, sinceSeconds(oldest[g]), attrs)
		}
		return nil
	}
	observeLedgers := func(ctx context.Context, o metric.Observer) error {
		required, err := a.ledgers.Read(ctx, a.cell, a.sortedReactors())
		if err != nil {
			return err
		}
		type group struct {
			kind  LedgerKind
			state LedgerState
		}
		counts := map[group]int64{}
		for _, l := range required {
			counts[group{ledgerKind(l), ledgerState(l)}]++
		}
		for g, n := range counts {
			o.ObserveInt64(ledgers, n, metric.WithAttributes(attribute.String("urdr.ledger.kind", string(g.kind)), attribute.String("urdr.ledger.state", string(g.state))))
		}
		return nil
	}
	observeReactors := func(ctx context.Context, o metric.Observer) error {
		if len(a.reactors) == 0 {
			return nil
		}
		ps, err := a.cellProgress(ctx)
		if err != nil {
			return err
		}
		here := a.failingHere()
		for _, p := range progresses(ps) {
			tags := followerAttrs("reactor", p.Name)
			if p.Source != "" {
				tags = append(tags, attribute.String("urdr.source", p.Source))
			}
			attrs := metric.WithAttributes(tags...)
			o.ObserveInt64(behind, int64(p.Behind), attrs)
			o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
			o.ObserveInt64(stopped, flag(p.Stopped || here[localFollower{p.Source, p.Name}] || here[localFollower{"", p.Name}]), attrs)
			o.ObserveInt64(parked, int64(p.Parked), attrs)
			o.ObserveInt64(full, int64(p.FullShards), attrs)
			o.ObserveFloat64(fullFor, sinceSeconds(p.FullSince), attrs)
			o.ObserveInt64(waiting, int64(p.Waiting), attrs)
			o.ObserveFloat64(waitingFor, sinceSeconds(p.WaitingSince), attrs)
			o.ObserveInt64(unknown, int64(p.UnknownSends), attrs)
			o.ObserveFloat64(unknownFor, sinceSeconds(p.UnknownSince), attrs)
			o.ObserveInt64(skips, int64(p.OperatorSkips), attrs)
			o.ObserveInt64(paused, flag(p.Paused), attrs)
			o.ObserveInt64(frozen, flag(p.Frozen), attrs)
		}
		return nil
	}
	a.life.status, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !a.running.Load() {
			return nil
		}
		o.ObserveInt64(overdue, a.overdue.Load())
		ctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		ctx, end := a.telemetry.startRoot(ctx, "urdr.observe")
		// Trouble of the Cell must not hide the reactors, or the reverse.
		err := errors.Join(observeReactors(ctx, o), observeCell(ctx, o), observeLedgers(ctx, o))
		end(err)
		return err
	}, all...)
}

func flag(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// sinceSeconds is zero for the zero time.
func sinceSeconds(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return max(0, time.Since(t).Seconds())
}
