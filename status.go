package urdr

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Status is how an application's background work is doing.
type Status struct {
	// Projections are the background projections and Reactors the
	// reactors, in the order they were registered; a partitioned reactor's
	// partitions are each named "<reactor>#<i>/<n>".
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
}

// Status reports how far each background projection and reactor is, how
// they fail, and how many scheduled commands are overdue, from the
// database: the same in every process.
func (a *App) Status(ctx context.Context) (Status, error) {
	var s Status
	list, err := a.engine.Store.Failures(ctx)
	if err != nil {
		return Status{}, engine.Failure(err)
	}
	failures := map[string]store.Failure{}
	for _, f := range list {
		failures[f.Name] = f
	}
	for _, b := range a.background {
		p, err := a.progress(ctx, b.name, failures[b.name], b.name)
		if err != nil {
			return Status{}, err
		}
		s.Projections = append(s.Projections, p)
	}
	for _, r := range a.reactors {
		for i, name := range r.followerNames() {
			// What a reactor gave up on is recorded under its name, and
			// counted on its first partition.
			skippedAs := ""
			if i == 0 {
				skippedAs = r.name
			}
			p, err := a.progress(ctx, name, failures[name], skippedAs)
			if err != nil {
				return Status{}, err
			}
			s.Reactors = append(s.Reactors, p)
		}
	}
	overdue, err := a.engine.Store.Overdue(ctx)
	if err != nil {
		return Status{}, engine.Failure(err)
	}
	s.Overdue = overdue
	return s, nil
}

// progress reports how far the named projection or reactor partition is,
// with its failure (none when f is zero) and the events skipped under
// skippedAs (none when it is empty).
func (a *App) progress(ctx context.Context, name string, f store.Failure, skippedAs string) (Progress, error) {
	p, err := a.engine.Store.Progress(ctx, name)
	if err != nil {
		return Progress{}, engine.Failure(err)
	}
	var skipped int
	if skippedAs != "" {
		list, err := a.engine.Store.Skipped(ctx, skippedAs)
		if err != nil {
			return Progress{}, engine.Failure(err)
		}
		skipped = len(list)
	}
	out := Progress{Name: name, Position: p.Position, Behind: p.Behind, Skipped: skipped}
	if f.Name != "" {
		out.Err, out.Failing, out.Since, out.UpdatedAt, out.Stopped = errors.New(f.Error), f.Position, f.Since, f.UpdatedAt, f.Stopped
	}
	if !p.Oldest.IsZero() {
		out.Lag = max(time.Since(p.Oldest), 0)
	}
	return out, nil
}

// Check reports whether the application is healthy, for a readiness
// endpoint: it fails when the database cannot be reached or a background
// projection has stopped in this process. A reactor retrying an event is
// not a failure, since it waits for something outside; Status shows it.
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
	overdue, _ := meter.Int64ObservableGauge("urdr.scheduled.overdue",
		metric.WithDescription("Scheduled commands that are due and not yet run."))
	_, _ = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		// Before Run, urdr's tables may not exist yet.
		if !a.running.Load() {
			return nil
		}
		ctx, cancel := context.WithTimeout(ctx, statusTimeout)
		defer cancel()
		s, err := a.Status(ctx)
		if err != nil {
			return err
		}
		here := a.failingHere()
		report := func(kind string, ps []Progress) {
			for _, p := range ps {
				attrs := metric.WithAttributes(attribute.String("urdr."+kind, p.Name))
				o.ObserveInt64(behind, int64(p.Behind), attrs)
				o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
				var s int64
				if here[p.Name] {
					s = 1
				}
				o.ObserveInt64(stopped, s, attrs)
				o.ObserveInt64(skipped, int64(p.Skipped), attrs)
			}
		}
		report("projection", s.Projections)
		report("reactor", s.Reactors)
		o.ObserveInt64(overdue, int64(s.Overdue))
		return nil
	}, behind, lag, stopped, skipped, overdue)
}
