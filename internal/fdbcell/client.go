//go:build fdb

package fdbcell

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type packet struct {
	ctxs      []context.Context
	requests  []*v.CommitDecisionRequest
	responses []*v.CommitDecisionResponse
	errors    []error
	done      chan struct{}
	timer     *time.Timer
	// sent is when the packet left the queue. tx is how its transaction
	// went, or zero when its members committed separately.
	sent time.Time
	tx   timing
}

type client struct {
	*gateway
	mu           sync.Mutex
	pending      *packet
	auditMu      sync.Mutex
	renewAt      atomic.Int64
	validUntil   atomic.Int64
	bgRunning    atomic.Bool
	nextPurgeAt  atomic.Int64
	purgeRunning atomic.Bool
}

// Client returns a co-located client with one bounded packet queue.
func (g *gateway) Client() *client { return &client{gateway: g} }

// CommitDecision keeps admitted requests alive until the shared call returns.
func (c *client) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.GetEphemeralOutcome() || c.outcomeRetention > 0 {
		c.maybePurgeOutcomes()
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
	p.responses, p.errors = c.commitPacketWithContexts(p.ctxs, p.requests, &p.tx)
}

func (c *client) maybePurgeOutcomes() {
	nowNS := c.now().UnixNano()
	next := c.nextPurgeAt.Load()
	if next == 0 {
		c.nextPurgeAt.CompareAndSwap(0, nowNS+int64(5*time.Minute))
		return
	}
	if nowNS < next || !c.purgeRunning.CompareAndSwap(false, true) {
		return
	}
	c.nextPurgeAt.Store(nowNS + int64(outcomePurgeInterval))
	go func() {
		defer c.purgeRunning.Store(false)
		bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = c.PurgeExpiredOutcomes(bgCtx, 2048)
	}()
}

// Pull renews the shared audit before delivery, without a background worker.
func (c *client) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.Pull(ctx, r)
}

func (c *client) ensureAudit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := c.now()
	nowNS := now.UnixNano()
	if nowNS < c.renewAt.Load() {
		return nil
	}
	if until := c.validUntil.Load(); until > 0 && nowNS < until-int64(skew) {
		if c.bgRunning.CompareAndSwap(false, true) {
			go func() {
				defer c.bgRunning.Store(false)
				bgCtx, cancel := context.WithTimeout(context.Background(), auditLifetime/2)
				defer cancel()
				_ = c.runIncrementalAudit(bgCtx)
			}()
		}
		return nil
	}
	c.auditMu.Lock()
	defer c.auditMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.now().UnixNano() < c.renewAt.Load() {
		return nil
	}
	return c.runIncrementalAudit(ctx)
}

func (c *client) runIncrementalAudit(ctx context.Context) error {
	expiry, err := c.auditIncremental(ctx)
	if err != nil {
		return err
	}
	untilNS := expiry.UnixNano()
	renewNS := expiry.Add(-auditLifetime / 2).UnixNano()
	for cur := c.validUntil.Load(); untilNS > cur && !c.validUntil.CompareAndSwap(cur, untilNS); cur = c.validUntil.Load() {
	}
	for cur := c.renewAt.Load(); renewNS > cur && !c.renewAt.CompareAndSwap(cur, renewNS); cur = c.renewAt.Load() {
	}
	c.maybePurgeOutcomes()
	return nil
}

// Passed can race the first pull, including from a separate App.
func (c *client) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.Passed(ctx, r)
}

func (c *client) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.RenewGrant(ctx, r)
}

func (c *client) CaptureReplay(ctx context.Context, r *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.CaptureReplay(ctx, r)
}

func (c *client) ReadReplay(ctx context.Context, r *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.ReadReplay(ctx, r)
}
