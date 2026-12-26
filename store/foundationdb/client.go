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

const (
	auditBackoffBase = time.Second
	auditBackoffMax  = 30 * time.Second
)

type auditFlight struct {
	done chan struct{}
	err  error
}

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
	mu                sync.Mutex
	pending           *packet
	auditMu           sync.Mutex
	auditInFlight     *auditFlight
	auditFails        int
	auditLastErr      error
	auditBackoffUntil atomic.Int64
	renewAt           atomic.Int64
	validUntil        atomic.Int64
	nextPurgeAt       atomic.Int64
	purgeRunning      atomic.Bool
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

// PullDelivery renews the shared audit before delivery, without a background
// worker. It includes the subscriber state at the grant's commit.
func (c *client) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.PullDelivery(ctx, r)
}

func (c *client) ensureAudit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	nowNS := c.clockNow().UnixNano()
	if nowNS < c.renewAt.Load() {
		return nil
	}
	if until := c.validUntil.Load(); until > 0 && nowNS < until-int64(skew) {
		if nowNS >= c.auditBackoffUntil.Load() {
			c.auditMu.Lock()
			if c.auditInFlight == nil && c.clockNow().UnixNano() >= c.auditBackoffUntil.Load() {
				c.startAuditFlightLocked()
			}
			c.auditMu.Unlock()
		}
		return nil
	}
	c.auditMu.Lock()
	if f := c.auditInFlight; f != nil {
		c.auditMu.Unlock()
		return waitAuditFlight(ctx, f)
	}
	nowNS = c.clockNow().UnixNano()
	if nowNS < c.renewAt.Load() {
		c.auditMu.Unlock()
		return nil
	}
	if nowNS < c.auditBackoffUntil.Load() && c.auditLastErr != nil {
		err := c.auditLastErr
		c.auditMu.Unlock()
		return err
	}
	f := c.startAuditFlightLocked()
	c.auditMu.Unlock()
	return waitAuditFlight(ctx, f)
}

func waitAuditFlight(ctx context.Context, f *auditFlight) error {
	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *client) startAuditFlightLocked() *auditFlight {
	f := &auditFlight{done: make(chan struct{})}
	c.auditInFlight = f
	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), auditLifetime/2)
		err := c.runIncrementalAudit(bgCtx)
		cancel()

		c.auditMu.Lock()
		f.err = err
		if err != nil {
			c.auditFails++
			c.auditLastErr = err
			backoff := min(auditBackoffBase<<min(c.auditFails-1, 5), auditBackoffMax)
			c.auditBackoffUntil.Store(c.clockNow().UnixNano() + int64(backoff))
		} else {
			c.auditFails = 0
			c.auditLastErr = nil
			c.auditBackoffUntil.Store(0)
		}
		c.auditInFlight = nil
		close(f.done)
		c.auditMu.Unlock()
	}()
	return f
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

// PassedEvent can also come before the first pull, when a restarted App clears
// the steps of acknowledged events.
func (c *client) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.PassedEvent(ctx, r)
}

func (c *client) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.RenewGrant(ctx, r)
}

func (c *client) ReleaseGrant(ctx context.Context, r *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.ReleaseGrant(ctx, r)
}

func (c *client) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.RecordEffect(ctx, r)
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
