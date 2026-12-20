package urdr

import (
	"context"
	"errors"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/adminsvc"
)

// Status summarizes the lag, failures, pauses, and overdue schedules of an App.
type Status struct {
	Reactors []Progress
	Overdue  int
}

// Progress summarizes a reactor or relay
// across all shards.
type Progress struct {
	Source      string // Database identity for cluster progress.
	Name        string
	TotalEvents uint64
	Behind      uint64
	Lag         time.Duration
	Skipped     int
	Err         error
	Failing     string
	Since       time.Time
	UpdatedAt   time.Time
	Stopped     bool
	Paused      bool
}

// Status reads aggregate progress across all shards from storage.
func (a *App) Status(ctx context.Context) (Status, error) {
	if a.remote != nil {
		if a.remote.status == nil {
			return Status{}, singleStoreError()
		}
		reactors := make([]string, len(a.reactors))
		for i, r := range a.reactors {
			reactors[i] = r.name
		}
		if a.remote.cell != nil {
			slices.Sort(reactors)
			st, err := adminsvc.ReadCellStatus(ctx, a.remote.cell, func() ([]adminsvc.Progress, error) {
				ps, err := a.remote.status(ctx, reactors)
				if err != nil {
					return nil, err
				}
				out := make([]adminsvc.Progress, len(ps))
				for i, p := range ps {
					out[i] = adminsvc.Progress{Source: p.Source, Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: p.Lag, Paused: p.Paused}
				}
				return out, nil
			})
			if err != nil {
				return Status{}, err
			}
			return Status{Reactors: progresses(st.Reactors), Overdue: st.Overdue}, nil
		}
		ps, err := a.remote.status(ctx, reactors)
		if err != nil {
			return Status{}, err
		}
		byName := make(map[string]*Reactor, len(a.reactors))
		for _, r := range a.reactors {
			byName[r.name] = r
		}
		for i := range ps {
			if r := byName[ps[i].Name]; r != nil {
				if err := r.Err(); err != nil {
					if ps[i].Err == nil {
						ps[i].Err = err
					}
					ps[i].Stopped = true
				}
			}
		}
		return Status{Reactors: ps}, nil
	}
	reactors := make([]string, len(a.reactors))
	for i, r := range a.reactors {
		reactors[i] = r.name
	}
	st, err := adminsvc.ReadStatus(ctx, a.engine.Store, reactors)
	if err != nil {
		return Status{}, err
	}
	return Status{Reactors: progresses(st.Reactors), Overdue: st.Overdue}, nil
}

func progresses(ps []adminsvc.Progress) []Progress {
	out := make([]Progress, len(ps))
	for i, p := range ps {
		out[i] = Progress{
			Source:      p.Source,
			Name:        p.Name,
			TotalEvents: p.TotalEvents,
			Behind:      p.Behind,
			Lag:         p.Lag,
			Skipped:     p.Skipped,
			Paused:      p.Paused,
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

// Check verifies connectivity to the event database.
func (a *App) Check(ctx context.Context) error {
	if a.remote != nil {
		return a.remote.check(ctx)
	}
	if _, err := a.engine.Store.Overdue(ctx); err != nil {
		return connect.NewError(connect.CodeUnavailable, "the database cannot be reached").WithCause(err)
	}
	return nil
}

type localFollower struct{ source, name string }

func (a *App) failingHere() map[localFollower]bool {
	here := map[localFollower]bool{}
	for _, r := range a.reactors {
		r.mu.Lock()
		for k := range r.errs {
			here[localFollower{k.source, r.name}] = true
		}
		r.mu.Unlock()
	}
	return here
}

const statusTimeout = 5 * time.Second

func (a *App) observeStatus(meter metric.Meter) {
	behind, _ := meter.Int64ObservableGauge("urdr.lag.events",
		metric.WithDescription("Events a reactor has not passed yet."))
	lag, _ := meter.Float64ObservableGauge("urdr.lag", metric.WithUnit("s"),
		metric.WithDescription("How long ago the oldest unread event was stored."))
	stopped, _ := meter.Int64ObservableGauge("urdr.stopped",
		metric.WithDescription("1 when a reactor is failing in this process."))
	skipped, _ := meter.Int64ObservableGauge("urdr.skipped",
		metric.WithDescription("Events a reactor gave up on."))
	paused, _ := meter.Int64ObservableGauge("urdr.paused",
		metric.WithDescription("1 when a reactor is paused."))
	overdue, _ := meter.Int64ObservableGauge("urdr.scheduled.overdue",
		metric.WithDescription("Scheduled commands that are due and not yet run."))
	a.life.status, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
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
				tags := followerAttrs(kind, p.Name)
				if p.Source != "" {
					tags = append(tags, attribute.String("urdr.source", p.Source))
				}
				attrs := metric.WithAttributes(tags...)
				o.ObserveInt64(behind, int64(p.Behind), attrs)
				o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
				var s int64
				if here[localFollower{p.Source, p.Name}] {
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
		report("reactor", s.Reactors)
		o.ObserveInt64(overdue, int64(s.Overdue))
		return nil
	}, behind, lag, stopped, skipped, paused, overdue)
}
