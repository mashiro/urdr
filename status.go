package urdr

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/adminsvc"
)

// Status summarizes the lag, failures, pauses, and overdue schedules of an App.
type Status struct {
	// Reactors holds relays too.
	Reactors []Progress
	// Overdue counts the scheduled commands that are due and have not run.
	Overdue int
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
}

// Status reads aggregate progress across all shards from storage.
func (a *App) Status(ctx context.Context) (Status, error) {
	st, err := adminsvc.ReadCellStatus(ctx, a.cell, func() ([]adminsvc.Progress, error) {
		return a.cellProgress(ctx)
	})
	if err != nil {
		return Status{}, undecided(err)
	}
	return Status{Reactors: progresses(st.Reactors), Overdue: st.Overdue}, nil
}

func (a *App) cellProgress(ctx context.Context) ([]adminsvc.Progress, error) {
	reactors := make([]string, len(a.reactors))
	for i, r := range a.reactors {
		reactors[i] = r.name
	}

	slices.Sort(reactors)
	ps, err := a.cell.SubscriberProgress(ctx, reactors)
	if err != nil {
		return nil, err
	}
	out := make([]adminsvc.Progress, len(ps))
	for i, p := range ps {
		out[i] = adminsvc.Progress{Source: p.Source, Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: p.Lag, Paused: p.Paused, Parked: p.Parked, HandlerVersion: p.HandlerVersion}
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

// Check verifies connectivity to the event database. It fails when the Cell
// now holds the log of another application than when the App first used it. The
// App then refuses commands, until its process is restarted.
func (a *App) Check(ctx context.Context) error {
	if err := a.cell.Check(ctx); err != nil {
		return undecided(err)
	}
	_, err := a.readIdentity(ctx)
	return undecided(err)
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
	behind, _ := meter.Int64ObservableGauge("urdr.lag.events",
		metric.WithDescription("Events a reactor has not passed yet."))
	lag, _ := meter.Float64ObservableGauge("urdr.lag", metric.WithUnit("s"),
		metric.WithDescription("How long ago the oldest unread event was stored."))
	stopped, _ := meter.Int64ObservableGauge("urdr.stopped",
		metric.WithDescription("1 when the Cell stopped a reactor on a shard, or when it is failing or refused in this process."))
	parked, _ := meter.Int64ObservableGauge("urdr.parked",
		metric.WithDescription("Streams that wait for a failed event of theirs."))
	paused, _ := meter.Int64ObservableGauge("urdr.paused",
		metric.WithDescription("1 when a reactor is paused."))
	overdue, _ := meter.Int64ObservableGauge("urdr.scheduled.overdue",
		metric.WithDescription("Ready timers on the latest pages polled by this scheduler."))
	a.life.status, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !a.running.Load() {
			return nil
		}
		o.ObserveInt64(overdue, a.overdue.Load())
		if len(a.reactors) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		ctx, end := a.telemetry.startRoot(ctx, "urdr.observe")
		ps, err := a.cellProgress(ctx)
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
				if p.Stopped || here[localFollower{p.Source, p.Name}] || here[localFollower{"", p.Name}] {
					s = 1
				}
				o.ObserveInt64(stopped, s, attrs)
				o.ObserveInt64(parked, int64(p.Parked), attrs)
				if kind == "reactor" {
					var is int64
					if p.Paused {
						is = 1
					}
					o.ObserveInt64(paused, is, attrs)
				}
			}
		}
		report("reactor", progresses(ps))
		return nil
	}, behind, lag, stopped, parked, paused, overdue)
}
