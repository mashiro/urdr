package foundationdb

import (
	"context"
	"sync"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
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
	rows []*v.RowChange
	size int
}
type groupResults []answer

// width selects a FIFO prefix of validated requests without waiting for more.
// Two of one stream or one effect do not see each other in one transaction.
func width(waiting []*job, limit int) int {
	seen := map[store.StreamRef]bool{}
	size, events := 0, 0
	for i, x := range waiting {
		ref, home := streamRef(x.r), cellatomic.Home(x.r, streamRef(x.r))
		size += x.size
		events += len(x.r.GetEvents())
		if i == limit || seen[ref] || seen[home] || size > 1<<20 || events > 256 {
			return i
		}
		seen[ref], seen[home] = true, true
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
	return g.commitPacketWithContexts(ctxs, commands, make([][]*v.RowChange, len(commands)), holder)
}

func (g *gateway) commitPacketWithContexts(ctxs []context.Context, commands []*v.CommitDecisionRequest, rows [][]*v.RowChange, holder *timing) ([]*v.CommitDecisionResponse, []error) {
	out := make([]*v.CommitDecisionResponse, len(commands))
	errs := make([]error, len(commands))
	if len(commands) == 0 {
		return out, errs
	}
	liveIdx := make([]int, 0, len(commands))
	liveJobs := make([]*job, 0, len(commands))
	for i, r := range commands {
		if err := ctxs[i].Err(); err != nil {
			errs[i] = err
			continue
		}
		liveIdx = append(liveIdx, i)
		size := decisionSize(r)
		for _, row := range rows[i] {
			size += cellatomic.RowCopies(row)
		}
		liveJobs = append(liveJobs, &job{ctx: ctxs[i], r: r, rows: rows[i], size: size})
	}
	if len(liveJobs) == 0 {
		return out, errs
	}
	batch := len(liveJobs) > 1 && len(liveJobs) <= 8
	if batch {
		for _, j := range liveJobs {
			if g.validateDecision(j.r) != nil {
				batch = false
				break
			}
		}
	}
	if batch && width(liveJobs, 8) == len(liveJobs) {
		for k, a := range g.commitStampedGroup(liveJobs, holder) {
			i := liveIdx[k]
			out[i], errs[i] = a.out, a.err
		}
	} else if len(liveJobs) == 1 {
		i := liveIdx[0]
		callCtx, cancel := context.WithTimeout(ctxs[i], packetTimeout)
		defer cancel()
		out[i], errs[i] = g.commitOne(withTiming(callCtx, holder), commands[i], rows[i])
	} else {
		// Concurrent transactions cannot share the packet's one timing.
		var wg sync.WaitGroup
		for _, i := range liveIdx {
			r := commands[i]
			wg.Go(func() {
				callCtx, cancel := context.WithTimeout(ctxs[i], packetTimeout)
				defer cancel()
				out[i], errs[i] = g.commitOne(withTiming(callCtx, nil), r, rows[i])
			})
		}
		wg.Wait()
	}
	return out, errs
}
