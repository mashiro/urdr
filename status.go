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

// Progress summarizes a group or relay across all shards. ops.ReadStatus reads it
// for an App.
type Progress struct {
	Source string // Database identity for cluster progress.
	Name   string
	// TotalEvents is how many events are stored, and Behind how many of them
	// the group has not passed. Lag is the age of the oldest of those.
	TotalEvents uint64
	Behind      uint64
	Lag         time.Duration
	// Parked is how many streams wait for a failed event of theirs to be
	// retried (WithMaxParked). Their events count in Behind and Lag. When more than 1,000
	// wait, Behind can count one event for each of the others.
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

// Outstanding tells what a group has not resolved, across all shards. The
// times are zero when there is nothing.
type Outstanding struct {
	// Oldest is the position of the oldest event that is not resolved: one that
	// the group has not passed, or one that waits in a parked stream. It was
	// stored at OldestAt. Lag is its age.
	Oldest   string
	OldestAt time.Time
	// FullShards have as many parked streams as WithMaxParked allows, so the
	// next failure stops the shard. The first of them has since FullSince.
	FullShards int
	FullSince  time.Time
	// Waiting is how many events wait for a View or a later release.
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
	// Frozen tells that a handover keeps the group from new events until the
	// operation ends (ops.Status.Operations).
	Frozen bool
}

// workLedger returns how to ask the ledger that this process uses for a group.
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

// ReadStatus implements operator.App.
func (a appOperator) ReadStatus(ctx context.Context) (adminsvc.Status, error) {
	st, err := adminsvc.ReadCellStatus(ctx, a.cell, &a.ledgers, func() ([]adminsvc.Progress, error) {
		return a.cellProgress(ctx)
	})
	if err != nil {
		return adminsvc.Status{}, undecided(err)
	}
	return st, nil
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
	behind := count("urdr.lag.events", "Events a group has not passed yet.")
	lag := seconds("urdr.lag", "How long ago the oldest unread event was stored.")
	stopped := count("urdr.stopped", "1 when the Cell stopped a group on a shard, or when it is failing or refused in this process.")
	parked := count("urdr.parked", "Streams that wait for a failed event of theirs.")
	full := count("urdr.parked.full", "Shards with as many parked streams as the group allows.")
	fullFor := seconds("urdr.parked.full.duration", "How long the first of these shards has been full.")
	waiting := count("urdr.waiting", "Events that wait for a View or for a process of a later release.")
	waitingFor := seconds("urdr.waiting.duration", "How long the first of these events has waited.")
	unknown := count("urdr.sends.unknown", "Tracked sends without a recorded decision, with those on their way.")
	unknownFor := seconds("urdr.sends.unknown.duration", "How long ago the first of these sends began.")
	paused := count("urdr.paused", "1 when a group is paused.")
	overdue := count("urdr.scheduled.overdue", "Ready timers on the latest pages polled by this scheduler.")
	audit := count("urdr.audit", "1 for the state of the log audit, on a storage that needs one.")
	auditAge := seconds("urdr.audit.age", "How long ago the log audit last succeeded.")
	operations := count("urdr.operations", "Operations on the deployment that have not ended.")
	operationsFor := seconds("urdr.operations.duration", "How long ago the oldest of these operations began.")
	frozen := count("urdr.frozen", "1 when a handover keeps a group from new events.")
	ledgers := count("urdr.ledger", "Ledgers outside of the backup that the Cell requires, by what this process finds.")
	skips, _ := meter.Int64ObservableCounter("urdr.operator.skips",
		metric.WithDescription("Events that an operator skipped and an acknowledgement has passed."))
	all = append(all, skips)

	observeCell := func(ctx context.Context, o metric.Observer) error {
		res, err := a.cell.ReadAudit(ctx, &v.ReadAuditRequest{})
		if err != nil {
			return err
		}
		now := res.GetAudit()
		if now.GetState() != v.AuditStatus_STATE_NOT_REQUIRED {
			for _, state := range []v.AuditStatus_State{v.AuditStatus_STATE_PENDING, v.AuditStatus_STATE_FRESH, v.AuditStatus_STATE_STALE, v.AuditStatus_STATE_DAMAGED} {
				o.ObserveInt64(audit, flag(state == now.GetState()), metric.WithAttributes(attribute.String("urdr.audit.state", adminsvc.EnumName(state, "STATE_"))))
			}
			if now.HasSucceededAt() {
				o.ObserveFloat64(auditAge, sinceSeconds(now.GetSucceededAt().AsTime()))
			}
		}
		running, err := adminsvc.Operations(ctx, a.cell)
		if err != nil {
			return err
		}
		type group struct{ kind, stage string }
		counts, oldest := map[group]int64{}, map[group]time.Time{}
		for _, op := range running {
			g := group{adminsvc.EnumName(op.GetKind(), "KIND_"), adminsvc.EnumName(op.GetStage(), "STAGE_")}
			if counts[g]++; counts[g] == 1 { // The oldest comes first.
				oldest[g] = op.GetBegunAt().AsTime()
			}
		}
		for g, n := range counts {
			attrs := metric.WithAttributes(attribute.String("urdr.operation.kind", g.kind), attribute.String("urdr.operation.stage", g.stage))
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
		type group struct{ kind, state string }
		counts := map[group]int64{}
		for _, l := range required {
			counts[group{adminsvc.EnumName(l.GetKind(), "KIND_"), adminsvc.EnumName(l.GetState(), "STATE_")}]++
		}
		for g, n := range counts {
			o.ObserveInt64(ledgers, n, metric.WithAttributes(attribute.String("urdr.ledger.kind", g.kind), attribute.String("urdr.ledger.state", g.state)))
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
		for _, p := range ps {
			tags := followerAttrs("reactor", p.Name)
			if p.Source != "" {
				tags = append(tags, attribute.String("urdr.source", p.Source))
			}
			attrs := metric.WithAttributes(tags...)
			o.ObserveInt64(behind, int64(p.Behind), attrs)
			o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
			o.ObserveInt64(stopped, flag(p.Failure.Stopped || here[localFollower{p.Source, p.Name}] || here[localFollower{"", p.Name}]), attrs)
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
		// Trouble of the Cell must not hide the groups, or the reverse.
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
