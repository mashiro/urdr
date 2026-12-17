//go:build fdb

package fdbcell

import (
	"context"
	"sync"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type packet struct {
	requests  []*v.CommitDecisionRequest
	responses []*v.CommitDecisionResponse
	errors    []error
	done      chan struct{}
	timer     *time.Timer
}

type client struct {
	*gateway
	mu      sync.Mutex
	pending *packet
}

// Client returns a co-located client with one bounded packet queue.
func (g *gateway) Client() urdrv1connect.ClusterServiceClient { return &client{gateway: g} }

// CommitDecision keeps admitted requests alive until the shared call returns.
func (c *client) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	return p.responses[i], p.errors[i]
}

func (c *client) send(p *packet) {
	defer close(p.done)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p.responses, p.errors = c.commitPacket(ctx, p.requests)
}
