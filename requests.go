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

const extendEvery = store.RequestClaim / 3

func (a *App) requestWork(c *runConfig) map[string]func(context.Context, store.Request) error {
	work := map[string]func(context.Context, store.Request) error{}
	for _, mv := range a.managedViews {
		if !mv.isBackground() {
			work[mv.viewName()] = func(ctx context.Context, r store.Request) error {
				if r.Kind != store.RequestRebuild {
					return connect.Errorf(connect.CodeFailedPrecondition, "an inline view is only rebuilt")
				}
				return mv.rebuild(ctx)
			}
		}
	}
	for _, bv := range a.bgViews {
		if c.runs(bv) {
			work[bv.viewName()] = func(ctx context.Context, r store.Request) error {
				switch r.Kind {
				case store.RequestRebuild:
					return bv.rebuild(ctx)
				case store.RequestRetry:
					return retried(bv.retry(ctx, r.Key))
				case store.RequestResume, store.RequestSkipFailed, store.RequestUnschedule, store.RequestPause:
					return connect.Errorf(connect.CodeFailedPrecondition, "a %s request is done when made, not run", r.Kind)
				}
				return connect.Errorf(connect.CodeFailedPrecondition, "a %s request is unknown", r.Kind)
			}
		}
	}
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
					return retried(b.Retry(ctx, r.Key))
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
				return retried(rc.Retry(ctx, r.Key))
			}
		}
	}
	return work
}

func retried(err error) error {
	if errors.Is(err, store.ErrNotSkipped) {
		return nil
	}
	return err
}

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
				engine.Sleep(ctx, 2*store.RequestClaim)
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-requested:
		case <-time.After(store.RequestClaim):
		}
	}
}

func (a *App) runRequest(ctx context.Context, r store.Request, do func(context.Context, store.Request) error, claimed time.Time) (left bool) {
	ctx, span := a.telemetry.tracer.Start(ctx, "urdr.request "+string(r.Kind)+" "+r.Name, trace.WithNewRoot(), trace.WithTimestamp(claimed), trace.WithAttributes(
		attribute.Int64("urdr.request", int64(r.ID)), attribute.String("urdr.request.kind", string(r.Kind)),
		attribute.String("urdr.request.name", r.Name), eventKeyAttr(r.Key)))
	defer span.End()
	st := a.engine.Store
	slog.InfoContext(ctx, "urdr: running a request", "request", r.ID, "kind", r.Kind, "name", r.Name, "event_key", r.Key, "actor", r.Actor)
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
