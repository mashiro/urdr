package foundationdb

import (
	"context"
	random "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type packet struct {
	ctxs      []context.Context
	requests  []*v.CommitDecisionRequest
	rows      [][]*v.RowChange
	responses []*v.CommitDecisionResponse
	errors    []error
	done      chan struct{}
	timer     *time.Timer
	// sent is when the packet left the queue. tx is how its transaction
	// went, or zero when its members committed separately.
	sent time.Time
	tx   timing
}

var _ Inspector = (*client)(nil)

type client struct {
	logposition.Log
	*gateway
	mu           sync.Mutex
	pending      *packet
	nextPurgeAt  atomic.Int64
	purgeRunning atomic.Bool
}

// client returns a co-located client with one bounded packet queue.
func (g *gateway) client() *client {
	return &client{gateway: g, Log: g.log}
}

// CommitDecision keeps admitted requests alive until the shared call returns.
func (c *client) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if r.GetEphemeralOutcome() || c.outcomeRetention > 0 {
		c.maybePurgeOutcomes()
	}
	return c.commit(ctx, r, nil)
}

// commit puts a decision and its rows in the next packet.
func (c *client) commit(ctx context.Context, r *v.CommitDecisionRequest, rows []*v.RowChange) (*v.CommitDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	queued := time.Now()
	c.mu.Lock()
	p := c.pending
	if p == nil {
		p = &packet{done: make(chan struct{})}
		c.pending = p
		p.timer = time.AfterFunc(250*time.Microsecond, func() {
			c.mu.Lock()
			if c.pending != p {
				c.mu.Unlock()
				return
			}
			c.pending = nil
			c.mu.Unlock()
			c.send(p)
		})
	}
	i := len(p.requests)
	p.ctxs = append(p.ctxs, ctx)
	p.requests = append(p.requests, r)
	p.rows = append(p.rows, rows)
	full := len(p.requests) == 8
	if full {
		p.timer.Stop()
		c.pending = nil
	}
	c.mu.Unlock()
	if full {
		go c.send(p)
	}
	select {
	case <-p.done:
	default:
		select {
		case <-p.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attribute.Int("urdr.fdb.packet", len(p.requests)), attribute.Int64("urdr.fdb.queue_us", micros(queued, p.sent)))
		if p.tx.attempts > 0 {
			span.SetAttributes(attribute.Int64("urdr.fdb.dispatch_us", micros(p.sent, p.tx.start)))
			span.SetAttributes(p.tx.commit()...)
		}
	}
	return p.responses[i], p.errors[i]
}

func (c *client) send(p *packet) {
	defer close(p.done)
	p.sent = time.Now()
	p.responses, p.errors = c.commitPacketWithContexts(p.ctxs, p.requests, p.rows, &p.tx)
}

func (c *client) maybePurgeOutcomes() {
	nowNS := c.clockNow().UnixNano()
	if nowNS < c.nextPurgeAt.Load() || !c.purgeRunning.CompareAndSwap(false, true) {
		return
	}
	// Reserve a short floor so concurrent callers do not spin before the worker reschedules.
	c.nextPurgeAt.Store(nowNS + int64(outcomePurgeBusyInterval))
	go func() {
		defer c.purgeRunning.Store(false)
		bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		n, err := c.PurgeExpiredOutcomes(bgCtx, outcomePurgeBatch)
		doneNS := c.clockNow().UnixNano()
		delay := outcomePurgeIdleInterval
		if err != nil || n >= outcomePurgeBatch {
			delay = outcomePurgeBusyInterval + time.Duration(random.Int64N(int64(outcomePurgeBusyInterval)))
		} else {
			delay += time.Duration(random.Int64N(int64(5 * time.Minute)))
		}
		c.nextPurgeAt.Store(doneNS + int64(delay))
	}()
}

// PullDelivery also collects expired outcomes, for a process that only delivers.
func (c *client) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	c.maybePurgeOutcomes()
	return c.gateway.PullDelivery(ctx, r)
}
