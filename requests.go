package urdr

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// extendEvery is how often the process running a request extends its
// claim, well within store.RequestClaim.
const extendEvery = store.RequestClaim / 3

// requestWork returns what this process runs requests for, by name: every
// inline projection, and the background projections and reactors it runs.
func (a *App) requestWork(c *runConfig) map[string]func(context.Context, store.Request) error {
	work := map[string]func(context.Context, store.Request) error{}
	for _, p := range a.inlines {
		work[p.name] = func(ctx context.Context, r store.Request) error {
			if r.Kind != store.RequestRebuild {
				return connect.Errorf(connect.CodeFailedPrecondition, "an inline projection is only rebuilt")
			}
			return p.Rebuild(ctx)
		}
	}
	for _, b := range a.background {
		if c.runs(b) {
			work[b.name] = func(ctx context.Context, r store.Request) error {
				switch r.Kind {
				case store.RequestRebuild:
					return b.Rebuild(ctx)
				case store.RequestRetry:
					return retried(b.Retry(ctx, r.Position))
				case store.RequestResume, store.RequestSkipFailed, store.RequestUnschedule, store.RequestPause:
					return connect.Errorf(connect.CodeFailedPrecondition, "a %s request is done when made, not run", r.Kind)
				}
				return connect.Errorf(connect.CodeFailedPrecondition, "a %s request is unknown", r.Kind)
			}
		}
	}
	for _, rc := range a.reactors {
		if c.runs(rc.asFollower()) {
			work[rc.name] = func(ctx context.Context, r store.Request) error {
				if r.Kind != store.RequestRetry {
					return connect.Errorf(connect.CodeFailedPrecondition, "a reactor is not rebuilt")
				}
				return retried(rc.Retry(ctx, r.Position))
			}
		}
	}
	return work
}

// retried is Retry's error, nil when the event is no longer skipped: an
// earlier run of the request (whose finish was not recorded) or another
// retry applied it.
func retried(err error) error {
	if errors.Is(err, store.ErrNotSkipped) {
		return nil
	}
	return err
}

// serveRequests claims and runs, one at a time, the requests for what this
// process runs, until ctx ends.
func (a *App) serveRequests(ctx context.Context, c *runConfig) {
	work := a.requestWork(c)
	names := slices.Sorted(maps.Keys(work))
	if len(names) == 0 {
		return
	}
	st := a.engine.Store
	for {
		requested := a.engine.Requested()
		looked := time.Now()
		claimed, err := st.ClaimRequests(ctx, names, 1)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: claiming requests failed; retrying", "err", err)
			if !engine.Sleep(ctx, time.Second) {
				return
			}
			continue
		}
		if len(claimed) == 1 {
			if left := a.runRequest(ctx, claimed[0], work[claimed[0].Name], looked); left {
				// Left to the processes running the projection's version,
				// once the claim runs out: this one waits as long again.
				engine.Sleep(ctx, 2*store.RequestClaim)
			}
			continue
		}
		// A claim of a process that stopped runs out without a notice.
		select {
		case <-ctx.Done():
			return
		case <-requested:
		case <-time.After(store.RequestClaim):
		}
	}
}

// runRequest runs a claimed request, extending its claim while it runs,
// and records how it finished. When ctx ends first, it records nothing:
// the claim runs out and another process runs the request. It is in a
// span, "urdr.request <kind> <name>", since claimed: the claim is what
// tells that there is a request, so the span begins with it but is
// started after it, and a look that claims none leaves no span. The span
// is a trace of its own. It reports whether the request is left to
// other processes, for which the caller then waits, after the span.
func (a *App) runRequest(ctx context.Context, r store.Request, do func(context.Context, store.Request) error, claimed time.Time) (left bool) {
	ctx, span := a.telemetry.tracer.Start(ctx, "urdr.request "+string(r.Kind)+" "+r.Name, trace.WithNewRoot(), trace.WithTimestamp(claimed), trace.WithAttributes(
		attribute.Int64("urdr.request", int64(r.ID)), attribute.String("urdr.request.kind", string(r.Kind)),
		attribute.String("urdr.request.name", r.Name), positionAttr(r.Position)))
	defer span.End()
	st := a.engine.Store
	slog.InfoContext(ctx, "urdr: running a request", "request", r.ID, "kind", r.Kind, "name", r.Name, "position", r.Position, "actor", r.Actor)
	began := time.Now()
	running, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		for engine.Sleep(running, extendEvery) {
			if err := st.ExtendRequest(running, r.ID); err != nil && running.Err() == nil {
				slog.WarnContext(ctx, "urdr: extending the claim on a request failed", "request", r.ID, "err", err)
			}
		}
	})
	err := do(ctx, r)
	stop()
	wg.Wait()
	if ctx.Err() != nil {
		return false
	}
	if errors.As(err, new(outdated)) {
		// This process runs another version of the projection than the
		// database's, as an older one does during a deploy: the request is
		// left to the processes running that version once the claim runs
		// out. The span says why, and ends before the caller's wait:
		// nothing is done for the request meanwhile.
		slog.WarnContext(ctx, "urdr: leaving a request to the processes running the projection's version", "request", r.ID, "err", err)
		span.AddEvent("urdr.request.left", trace.WithAttributes(attribute.String("urdr.reason", err.Error())))
		return true
	}
	var failure string
	if err != nil {
		fail(span, err)
		failure = err.Error()
		slog.ErrorContext(ctx, "urdr: a request failed", "request", r.ID, "kind", r.Kind, "name", r.Name, "took", time.Since(began), "err", err)
	} else {
		slog.InfoContext(ctx, "urdr: a request succeeded", "request", r.ID, "kind", r.Kind, "name", r.Name, "took", time.Since(began))
	}
	if err := st.FinishRequest(ctx, r.ID, failure); err != nil {
		slog.WarnContext(ctx, "urdr: recording that a request finished failed", "request", r.ID, "err", err)
	}
	return false
}
