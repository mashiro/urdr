package urdr

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/store"
)

// Status summarizes the lag, failures, pauses, and overdue schedules of an App.
type Status struct {
	Projections []Progress
	Reactors    []Progress
	Overdue     int
}

// Progress summarizes a background view, SQL projection, reactor, or relay
// across all shards.
type Progress struct {
	Name        string
	TotalEvents uint64
	Behind      uint64
	Lag         time.Duration
	Skipped     int
	Err         error
	Failing     store.EventKey
	Since       time.Time
	UpdatedAt   time.Time
	Stopped     bool
	Paused      bool
}

// Status reads aggregate progress across all shards from PostgreSQL.
func (a *App) Status(ctx context.Context) (Status, error) {
	projections := make([]string, 0, len(a.bgViews)+len(a.background))
	for _, bv := range a.bgViews {
		projections = append(projections, bv.followerName())
	}
	for _, b := range a.background {
		projections = append(projections, b.name)
	}
	reactors := make([]string, len(a.reactors))
	for i, r := range a.reactors {
		reactors[i] = r.name
	}
	st, err := adminsvc.ReadStatus(ctx, a.engine.Store, projections, reactors)
	if err != nil {
		return Status{}, err
	}
	ps := progresses(st.Projections)
	for i, bv := range a.bgViews {
		ps[i].Name = bv.viewName()
	}
	return Status{Projections: ps, Reactors: progresses(st.Reactors), Overdue: st.Overdue}, nil
}

func progresses(ps []adminsvc.Progress) []Progress {
	out := make([]Progress, len(ps))
	for i, p := range ps {
		out[i] = Progress{
			Name:        p.Name,
			TotalEvents: p.TotalEvents,
			Behind:      p.Behind,
			Lag:         p.Lag,
			Skipped:     p.Skipped,
			Paused:      p.Paused,
		}
		if f := p.Failure; f.Name != "" {
			out[i].Err = errors.New(f.Error)
			out[i].Failing = f.Key
			out[i].Since = f.Since
			out[i].UpdatedAt = f.UpdatedAt
			out[i].Stopped = f.Stopped
		}
	}
	return out
}

// Check verifies PostgreSQL connectivity and that no background view or
// projection has stopped in this process.
func (a *App) Check(ctx context.Context) error {
	if _, err := a.engine.Store.Overdue(ctx); err != nil {
		return connect.NewError(connect.CodeUnavailable, "the database cannot be reached").WithCause(err)
	}
	for _, bv := range a.bgViews {
		if err := bv.stopped(); err != nil {
			return connect.Errorf(connect.CodeUnavailable, "view %s has stopped: %v", bv.viewName(), err).WithCause(err)
		}
	}
	for _, b := range a.background {
		if err := b.Err(); err != nil {
			return connect.Errorf(connect.CodeUnavailable, "projection %s has stopped: %v", b.name, err).WithCause(err)
		}
	}
	return nil
}

func (a *App) failingHere() map[string]bool {
	here := map[string]bool{}
	for _, bv := range a.bgViews {
		here[bv.viewName()] = bv.stopped() != nil
	}
	for _, b := range a.background {
		here[b.name] = b.Err() != nil || b.retryingErr() != nil
	}
	for _, r := range a.reactors {
		here[r.name] = r.Err() != nil
	}
	return here
}

const statusTimeout = 5 * time.Second

func (a *App) observeStatus(meter metric.Meter) {
	behind, _ := meter.Int64ObservableGauge("urdr.lag.events",
		metric.WithDescription("Events a background view, projection or reactor has not passed yet."))
	lag, _ := meter.Float64ObservableGauge("urdr.lag", metric.WithUnit("s"),
		metric.WithDescription("How long ago the oldest unread event was stored."))
	stopped, _ := meter.Int64ObservableGauge("urdr.stopped",
		metric.WithDescription("1 when a background view, projection or reactor is failing in this process."))
	skipped, _ := meter.Int64ObservableGauge("urdr.skipped",
		metric.WithDescription("Events a background view, projection or reactor gave up on."))
	paused, _ := meter.Int64ObservableGauge("urdr.paused",
		metric.WithDescription("1 when a reactor is paused."))
	overdue, _ := meter.Int64ObservableGauge("urdr.scheduled.overdue",
		metric.WithDescription("Scheduled commands that are due and not yet run."))
	_, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !a.running.Load() {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		ctx, end := a.telemetry.startRoot(ctx, "urdr.observe")
		s, err := a.Status(ctx)
		end(err)
		if err != nil {
			return err
		}
		here := a.failingHere()
		report := func(kind string, ps []Progress) {
			for _, p := range ps {
				attrs := metric.WithAttributes(followerAttrs(kind, p.Name)...)
				o.ObserveInt64(behind, int64(p.Behind), attrs)
				o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
				var s int64
				if here[p.Name] {
					s = 1
				}
				o.ObserveInt64(stopped, s, attrs)
				o.ObserveInt64(skipped, int64(p.Skipped), attrs)
				if kind == "reactor" {
					var is int64
					if p.Paused {
						is = 1
					}
					o.ObserveInt64(paused, is, attrs)
				}
			}
		}
		report("projection", s.Projections)
		report("reactor", s.Reactors)
		o.ObserveInt64(overdue, int64(s.Overdue))
		return nil
	}, behind, lag, stopped, skipped, paused, overdue)
}
