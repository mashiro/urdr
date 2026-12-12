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

func (a *App) requestWork(c *runConfig, db store.Store) map[string]func(context.Context, store.Request) error {
	work := map[string]func(context.Context, store.Request) error{}
	for _, rc := range a.reactors {
		if c.runs(rc.asFollower()) {
			work[rc.name] = func(ctx context.Context, r store.Request) error {
				if r.Kind != store.RequestRetry {
					return connect.Errorf(connect.CodeFailedPrecondition, "a reactor is not rebuilt")
				}
				return retried(rc.retry(ctx, db, r.Key))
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

func (a *App) serveRequests(ctx context.Context, c *runConfig, e *engine.Engine) {
	work := a.requestWork(c, e.Store)
	names := slices.Sorted(maps.Keys(work))
	if len(names) == 0 {
		return
	}
	st := e.Store
	for {
		requested := e.Requested()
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
			if left := a.runRequest(ctx, st, claimed[0], work[claimed[0].Name], looked); left {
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

func (a *App) runRequest(ctx context.Context, st store.Store, r store.Request, do func(context.Context, store.Request) error, claimed time.Time) (left bool) {
	ctx, span := a.telemetry.tracer.Start(ctx, "urdr.request "+string(r.Kind)+" "+r.Name, trace.WithNewRoot(), trace.WithTimestamp(claimed), trace.WithAttributes(
		attribute.Int64("urdr.request", int64(r.ID)), attribute.String("urdr.request.kind", string(r.Kind)),
		attribute.String("urdr.request.name", r.Name), eventKeyAttr(r.Key)))
	defer span.End()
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
