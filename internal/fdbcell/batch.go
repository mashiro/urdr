//go:build fdb

package fdbcell

import (
	"context"
	"sync"
	"time"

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

const packetTimeout = 5 * time.Second

// commitPacket batches distinct streams and falls back to independent decisions.
func (g *gateway) commitPacket(ctx context.Context, commands []*v.CommitDecisionRequest) ([]*v.CommitDecisionResponse, []error) {
	ctxs := make([]context.Context, len(commands))
	for i := range ctxs {
		ctxs[i] = ctx
	}
	var holder *timing
	if h, ok := ctx.Value(timingKey{}).(*timing); ok {
		holder = h
	}
	return g.commitPacketWithContexts(ctxs, commands, holder)
}

func (g *gateway) commitPacketWithContexts(ctxs []context.Context, commands []*v.CommitDecisionRequest, holder *timing) ([]*v.CommitDecisionResponse, []error) {
	out := make([]*v.CommitDecisionResponse, len(commands))
	errs := make([]error, len(commands))
	if len(commands) == 0 {
		return out, errs
	}
	allDone := true
	for _, c := range ctxs {
		if c.Err() == nil {
			allDone = false
			break
		}
	}
	if allDone {
		for i, c := range ctxs {
			errs[i] = c.Err()
		}
		return out, errs
	}
	jobs := make([]*job, len(commands))
	batch := len(commands) > 1 && len(commands) <= 8
	for i, r := range commands {
		if ctxs[i].Err() != nil || g.validateDecision(r) != nil {
			batch = false
		}
		jobs[i] = &job{ctx: ctxs[i], r: r, size: proto.Size(r)}
	}
	if batch && width(jobs, 8) == len(jobs) {
		for i, a := range g.commitStampedGroup(jobs, holder) {
			out[i], errs[i] = a.out, a.err
		}
	} else if len(commands) == 1 {
		callCtx, cancel := context.WithTimeout(ctxs[0], packetTimeout)
		defer cancel()
		out[0], errs[0] = g.CommitDecision(withTiming(callCtx, holder), commands[0])
	} else {
		// Concurrent transactions cannot share the packet's one timing.
		var wg sync.WaitGroup
		for i, r := range commands {
			wg.Go(func() {
				callCtx, cancel := context.WithTimeout(ctxs[i], packetTimeout)
				defer cancel()
				out[i], errs[i] = g.CommitDecision(withTiming(callCtx, nil), r)
			})
		}
		wg.Wait()
	}
	return out, errs
}
