//go:build fdb

package fdbcell

import (
	"context"
	"sync"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type packet struct {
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
	mu      sync.Mutex
	pending *packet
	auditMu sync.Mutex
	renew   time.Time
}

// Client returns a co-located client with one bounded packet queue.
func (g *gateway) Client() *client { return &client{gateway: g} }

// CommitDecision keeps admitted requests alive until the shared call returns.
func (c *client) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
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
	p.requests = append(p.requests, r)
	full := len(p.requests) == 8
	if full {
		p.timer.Stop()
		c.pending = nil
	}
	c.mu.Unlock()
	if full {
		c.send(p)
	}
	<-p.done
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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p.responses, p.errors = c.commitPacket(withTiming(ctx, &p.tx), p.requests)
}

// Pull renews the shared audit before delivery, without a background worker.
func (c *client) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.Pull(ctx, r)
}

func (c *client) ensureAudit(ctx context.Context) error {
	c.auditMu.Lock()
	defer c.auditMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := c.now()
	if now.Before(c.renew) {
		return nil
	}
	if err := c.Audit(ctx); err != nil {
		return err
	}
	c.renew = now.Add(auditLifetime / 2)
	return nil
}

// Passed can race the first pull, including from a separate App.
func (c *client) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.Passed(ctx, r)
}
