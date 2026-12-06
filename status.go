package urdr

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/adminsvc"
)

// Status is how an application's background work is doing.
type Status struct {
	// Projections are the background projections and Reactors the
	// reactors and relays, in the order they were registered; a
	// partitioned reactor's partitions are each named "<reactor>#<i>/<n>".
	Projections []Progress
	Reactors    []Progress
	// Overdue counts the scheduled commands that are due and not yet run.
	Overdue int
}

// Progress is how far a background projection or a reactor is.
type Progress struct {
	Name string
	// Position is the position of the last event it passed, or 0.
	Position uint64
	// Behind counts the events it has not passed yet, and Lag is how long
	// ago the oldest of them was stored (0 when it is caught up).
	Behind uint64
	Lag    time.Duration
	// Skipped counts the events it gave up on; a reactor's are all counted
	// on its first partition.
	Skipped int
	// Err is why a projection stopped, or the error it or a reactor is
	// retrying, as the process running it recorded it; nil when it runs
	// fine. Failing is the position of the event it fails on (0 when it is
	// not known), Since when it began failing there and UpdatedAt when it
	// was last recorded.
	Err       error
	Failing   uint64
	Since     time.Time
	UpdatedAt time.Time
	// Stopped is whether a projection stopped on the event and waits for
	// Resume, SkipFailed or Rebuild, rather than retrying it.
	Stopped bool
	// Paused is whether a reactor is paused (Reactor.Pause) and begins no
	// reaction until Reactor.Resume: every partition of it says so.
	Paused bool
}

// Status reports how far each background projection and reactor is, how
// they fail, which reactors are paused, and how many scheduled commands
// are overdue, from the database: the same in every process.
func (a *App) Status(ctx context.Context) (Status, error) {
	projections := make([]string, len(a.background))
	for i, b := range a.background {
		projections[i] = b.name
	}
	reactors := make([]adminsvc.Follower, len(a.reactors))
	for i, r := range a.reactors {
		reactors[i] = adminsvc.Follower{Name: r.name, Partitions: r.partitions}
	}
	st, err := adminsvc.ReadStatus(ctx, a.engine.Store, projections, reactors)
	if err != nil {
		return Status{}, err
	}
	return Status{Projections: progresses(st.Projections), Reactors: progresses(st.Reactors), Overdue: st.Overdue}, nil
}

func progresses(ps []adminsvc.Progress) []Progress {
	out := make([]Progress, len(ps))
	for i, p := range ps {
		out[i] = Progress{Name: p.Name, Position: p.Position, Behind: p.Behind, Lag: p.Lag, Skipped: p.Skipped, Paused: p.Paused}
		if f := p.Failure; f.Name != "" {
			out[i].Err, out[i].Failing, out[i].Since, out[i].UpdatedAt, out[i].Stopped = errors.New(f.Error), f.Position, f.Since, f.UpdatedAt, f.Stopped
		}
	}
	return out
}

// Check reports whether the application is healthy, for a readiness
// endpoint: it fails when the database cannot be reached or a background
// projection has stopped in this process. A reactor retrying an event is
// not a failure, since it waits for something outside, and neither is a
// paused one, which an operator paused; Status shows both.
// Restarting the process does not resume a projection, so Check is not
// for a liveness probe.
func (a *App) Check(ctx context.Context) error {
	if _, err := a.engine.Store.Overdue(ctx); err != nil {
		return connect.NewError(connect.CodeUnavailable, "the database cannot be reached").WithCause(err)
	}
	for _, b := range a.background {
		if err := b.Err(); err != nil {
			return connect.Errorf(connect.CodeUnavailable, "projection %s has stopped: %v", b.name, err).WithCause(err)
		}
	}
	return nil
}

// failingHere reports, by name, which background projections and reactor
// partitions have stopped or are retrying in this process: urdr.stopped
// is this process's, so that each process reports only its own.
func (a *App) failingHere() map[string]bool {
	here := map[string]bool{}
	for _, b := range a.background {
		here[b.name] = b.Err() != nil || b.retryingErr() != nil
	}
	for _, r := range a.reactors {
		for i, name := range r.followerNames() {
			here[name] = r.partitionErr(i) != nil
		}
	}
	return here
}

// statusTimeout bounds how long reporting the status metrics may take.
const statusTimeout = 5 * time.Second

// observeStatus reports Status as metrics whenever they are collected.
func (a *App) observeStatus(meter metric.Meter) {
	behind, _ := meter.Int64ObservableGauge("urdr.lag.events",
		metric.WithDescription("Events a background projection or reactor has not passed yet."))
	lag, _ := meter.Float64ObservableGauge("urdr.lag", metric.WithUnit("s"),
		metric.WithDescription("How long ago the oldest event a background projection or reactor has not passed was stored."))
	stopped, _ := meter.Int64ObservableGauge("urdr.stopped",
		metric.WithDescription("1 when a background projection has stopped or is retrying, or a reactor is retrying, in this process."))
	skipped, _ := meter.Int64ObservableGauge("urdr.skipped",
		metric.WithDescription("Events a background projection or reactor gave up on."))
	paused, _ := meter.Int64ObservableGauge("urdr.paused",
		metric.WithDescription("1 when a reactor is paused."))
	overdue, _ := meter.Int64ObservableGauge("urdr.scheduled.overdue",
		metric.WithDescription("Scheduled commands that are due and not yet run."))
	_, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		// Before Run, urdr's tables may not exist yet.
		if !a.running.Load() {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		// What the gauges read from the database, each time they are
		// collected.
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
					// The database's, so every process reports it.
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
