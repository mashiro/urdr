package urdr

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/mashiro/urdr/internal/engine"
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
	// Err is, in this process, why a projection stopped or the error it or
	// a reactor is retrying; nil when it is running fine.
	Err error
	// Stopped is whether a projection has stopped in this process (Err
	// says why), rather than retrying.
	Stopped bool
}

// Status reports how far each background projection and reactor is, and
// how many scheduled commands are overdue. Positions and counts are the
// database's, shared by every process; Err is this process's.
func (a *App) Status(ctx context.Context) (Status, error) {
	var s Status
	for _, b := range a.background {
		failing := b.Err()
		stopped := failing != nil
		if !stopped {
			failing = b.retryingErr()
		}
		p, err := a.progress(ctx, b.name, failing)
		if err != nil {
			return Status{}, err
		}
		p.Stopped = stopped
		s.Projections = append(s.Projections, p)
	}
	for _, r := range a.reactors {
		for i, name := range r.followerNames() {
			p, err := a.progress(ctx, name, r.partitionErr(i))
			if err != nil {
				return Status{}, err
			}
			// What a reactor gave up on is recorded under its name, and
			// counted on its first partition.
			p.Skipped = 0
			if i == 0 {
				if p.Skipped, err = a.skippedCount(ctx, r.name); err != nil {
					return Status{}, err
				}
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

func (a *App) progress(ctx context.Context, name string, failing error) (Progress, error) {
	st := a.engine.Store
	p, err := st.Progress(ctx, name)
	if err != nil {
		return Progress{}, engine.Failure(err)
	}
	skipped, err := a.skippedCount(ctx, name)
	if err != nil {
		return Progress{}, err
	}
	out := Progress{Name: name, Position: p.Position, Behind: p.Behind, Skipped: skipped, Err: failing}
	if !p.Oldest.IsZero() {
		out.Lag = max(time.Since(p.Oldest), 0)
	}
	return out, nil
}

// skippedCount counts the events the named projection or reactor gave up
// on.
func (a *App) skippedCount(ctx context.Context, name string) (int, error) {
	skipped, err := a.engine.Store.Skipped(ctx, name)
	if err != nil {
		return 0, engine.Failure(err)
	}
	return len(skipped), nil
}

// Check reports whether the application is healthy, for a health or
// readiness endpoint: it fails when the database cannot be reached or a
// background projection has stopped in this process. A reactor retrying
// an event is not a failure, since it waits for something outside;
// Status shows it.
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

// statusTimeout bounds how long reporting the status metrics may take.
const statusTimeout = 5 * time.Second

// observeStatus reports Status as metrics whenever they are collected.
func (a *App) observeStatus(meter metric.Meter) {
	behind, _ := meter.Int64ObservableGauge("urdr.lag.events",
		metric.WithDescription("Events a background projection or reactor has not passed yet."))
	lag, _ := meter.Float64ObservableGauge("urdr.lag", metric.WithUnit("s"),
		metric.WithDescription("How long ago the oldest event a background projection or reactor has not passed was stored."))
	stopped, _ := meter.Int64ObservableGauge("urdr.stopped",
		metric.WithDescription("1 when a background projection has stopped, or a reactor is retrying, in this process."))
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
		report := func(kind string, ps []Progress) {
			for _, p := range ps {
				attrs := metric.WithAttributes(attribute.String("urdr."+kind, p.Name))
				o.ObserveInt64(behind, int64(p.Behind), attrs)
				o.ObserveFloat64(lag, p.Lag.Seconds(), attrs)
				var s int64
				if p.Err != nil {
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
