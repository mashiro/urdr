//go:build fdb

package fdbcell

import (
	"context"
	"sync"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

type streamMessage interface {
	GetStreamType() string
	GetStreamId() string
}

func streamRef(m streamMessage) store.StreamRef {
	return store.StreamRef{Type: m.GetStreamType(), ID: m.GetStreamId()}
}

type answer struct {
	out *v.CommitDecisionResponse
	err error
}

type job struct {
	ctx  context.Context
	r    *v.CommitDecisionRequest
	size int
}
type groupResults []answer

// width selects a FIFO prefix of validated requests without waiting for more.
func width(waiting []*job, limit int) int {
	seen := map[store.StreamRef]bool{}
	size, events := 0, 0
	for i, x := range waiting {
		ref := streamRef(x.r)
		size += x.size
		events += len(x.r.GetEvents())
		if i == limit || seen[ref] || size > 1<<20 || events > 256 {
			return i
		}
		seen[ref] = true
	}
	return len(waiting)
}

// commitPacket batches distinct streams and falls back to independent decisions.
func (g *gateway) commitPacket(ctx context.Context, commands []*v.CommitDecisionRequest) ([]*v.CommitDecisionResponse, []error) {
	jobs := make([]*job, len(commands))
	batch := len(commands) > 1 && len(commands) <= 8
	for i, r := range commands {
		if g.validateDecision(r) != nil {
			batch = false
			break
		}
		jobs[i] = &job{ctx: ctx, r: r, size: proto.Size(r)}
	}
	out := make([]*v.CommitDecisionResponse, len(commands))
	errs := make([]error, len(commands))
	if batch && width(jobs, 8) == len(jobs) {
		for i, a := range g.commitStampedGroup(jobs) {
			out[i], errs[i] = a.out, a.err
		}
	} else {
		// Concurrent transactions cannot share the packet's one timing.
		if len(commands) > 1 {
			ctx = withTiming(ctx, nil)
		}
		var wg sync.WaitGroup
		for i, r := range commands {
			wg.Go(func() { out[i], errs[i] = g.CommitDecision(ctx, r) })
		}
		wg.Wait()
	}
	return out, errs
}
