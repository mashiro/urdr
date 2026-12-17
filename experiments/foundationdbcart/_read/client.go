package urdr

import (
	"context"
	"sync"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
)

// DenseRead keeps page validation errors scoped to the requested prefix.
type DenseRead struct {
	Outcome *v.CommitDecisionResponse
	Page    *v.ReadHistoryResponse
	PageErr error
}

type denseCombined func(context.Context, *v.LookupDecisionRequest) (*DenseRead, error)

// DenseReads configures one private App before registration. Pass nil for
// client to keep the existing Connect client.
func DenseReads(a *App, client urdrv1connect.ClusterServiceClient, mode string, combined denseCombined) {
	if client != nil {
		a.remote.ClusterServiceClient = client
	}
	switch mode {
	case "serial", "parallel":
	case "combined":
		if combined == nil {
			panic("missing combined reader")
		}
	default:
		panic("unknown dense read mode")
	}
	a.remote.mode, a.remote.combined = mode, combined
}

type denseKey struct{}
type densePage struct {
	ref  store.StreamRef
	page *v.ReadHistoryResponse
	err  error
}

func (r *remoteClient) denseLookup(ctx context.Context, ref store.StreamRef, req *v.LookupDecisionRequest, eligible bool) (*v.LookupDecisionResponse, context.Context, error) {
	if r.mode != "" {
		// Preserve the original wire requests in the historical comparison.
		req.ClearHistoryAfterVersion()
	}
	if !eligible || r.mode == "" || r.mode == "serial" {
		out, err := r.LookupDecision(ctx, req)
		return out, ctx, err
	}
	if err := ctx.Err(); err != nil {
		return nil, ctx, err
	}
	p := densePage{ref: ref}
	var lookup *v.LookupDecisionResponse
	var err error
	if r.mode == "combined" {
		read, e := r.combined(ctx, req)
		if e != nil {
			return nil, ctx, e
		}
		p.page, p.err = read.Page, read.PageErr
		lookup = v.LookupDecisionResponse_builder{Outcome: read.Outcome}.Build()
	} else {
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			p.page, p.err = r.ReadHistory(child, v.ReadHistoryRequest_builder{StreamId: ref.ID}.Build())
		})
		lookup, err = r.LookupDecision(ctx, req)
		if err != nil || lookup.HasOutcome() {
			cancel()
		}
		wg.Wait()
	}
	if err != nil || lookup.HasOutcome() {
		return lookup, ctx, err
	}
	if err = ctx.Err(); err != nil {
		return nil, ctx, err
	}
	return lookup, context.WithValue(ctx, denseKey{}, p), nil
}

func (r *remoteClient) denseHistory(ctx context.Context, ref store.StreamRef, after, through uint64) (*v.ReadHistoryResponse, error) {
	if after == 0 && through == 0 {
		if p, ok := ctx.Value(denseKey{}).(densePage); ok && p.ref == ref {
			return p.page, p.err
		}
	}
	return r.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: ref.ID, AfterVersion: after, ThroughVersion: through}.Build())
}
