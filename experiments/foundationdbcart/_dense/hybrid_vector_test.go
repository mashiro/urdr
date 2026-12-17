//go:build densesystem

package main

import (
	"context"
	"encoding/binary"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	wirepb "github.com/mashiro/urdr/experiments/foundationdbcart/_probe/wire/v1"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/wire/v1/wirev1connect"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"google.golang.org/protobuf/proto"
)

func vectorLimit() int {
	if os.Getenv("HYBRID_WIDER") == "1" {
		return 16
	}
	return 8
}

type vectorServer struct{ *readCounts }

func vectorHandler(g *readCounts) http.Handler {
	server := connect.NewServer()
	wirev1connect.RegisterTransportServiceHandler(server, vectorServer{g})
	urdrv1connect.RegisterClusterServiceHandler(server, g)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server, connecthttp.WithCompressMinBytes(1024))
	return mux
}

func (s vectorServer) Submit(ctx context.Context, req *wirepb.SubmitRequest) (*wirepb.SubmitResponse, error) {
	commands := req.GetCommands()
	if len(commands) == 0 || len(commands) > vectorLimit() {
		return nil, invalid()
	}
	results := make([]*wirepb.Result, len(commands))
	if jobs := s.packetJobs(ctx, commands); len(jobs) > 0 {
		var clock writeClock
		answers := s.gateway.commitStampedGroup(jobs, &clock)
		for i, answer := range answers {
			results[i] = wireResult(answer.out, answer.err)
			if s.observeWrite != nil {
				s.observeWrite(&clock, answer.out, answer.err)
			}
		}
		s.commits.Add(int32(len(jobs)))
	} else {
		var wg sync.WaitGroup
		for i, r := range commands {
			wg.Go(func() { results[i] = wireResult(s.CommitDecision(ctx, r)) })
		}
		wg.Wait()
	}
	return wirepb.SubmitResponse_builder{Results: results}.Build(), nil
}

func wireResult(out *v.CommitDecisionResponse, err error) *wirepb.Result {
	if err != nil {
		failure := wirepb.Failure_builder{Code: uint32(connect.CodeOf(err)), Message: err.Error()}.Build()
		return wirepb.Result_builder{Failure: failure}.Build()
	}
	return wirepb.Result_builder{Decision: out}.Build()
}

func (s vectorServer) packetJobs(ctx context.Context, commands []*v.CommitDecisionRequest) []*job {
	if !s.hybrid || os.Getenv("HYBRID_PACKET") != "1" || len(commands) < 2 {
		return nil
	}
	jobs := make([]*job, len(commands))
	for i, r := range commands {
		if validateDecision(r) != nil {
			return nil
		}
		jobs[i] = &job{ctx: ctx, r: r, size: proto.Size(r)}
	}
	if width(jobs, vectorLimit()) != len(jobs) {
		return nil
	}
	return jobs
}

type vectorClient struct {
	urdrv1connect.ClusterServiceClient
	submit  wirev1connect.TransportServiceClient
	limit   int
	wait    time.Duration
	calls   atomic.Int64
	mu      sync.Mutex
	pending [4]*packet
	heads   *headCache
}

type packet struct {
	requests []*v.CommitDecisionRequest
	response *wirepb.SubmitResponse
	err      error
	done     chan struct{}
	timer    *time.Timer
}

func newVector(endpoint string, client *http.Client) *vectorClient {
	c := connect.NewClient(connecthttp.NewTransport(client, endpoint))
	return packetClient(urdrv1connect.NewClusterServiceClient(c), wirev1connect.NewTransportServiceClient(c))
}

func packetClient(rpc urdrv1connect.ClusterServiceClient, submit wirev1connect.TransportServiceClient) *vectorClient {
	return &vectorClient{ClusterServiceClient: rpc, submit: submit, limit: vectorLimit(), wait: 250 * time.Microsecond}
}

// stripe groups writers by the last local commit version. The queue
// never authorizes a cache read. The transaction checks every member.
func (c *vectorClient) stripe(id string, now time.Time) int {
	if c.heads == nil {
		return 0
	}
	c.heads.mu.Lock()
	h, ok := c.heads.byID[id]
	c.heads.mu.Unlock()
	if !ok || now.Before(h.at) || now.Sub(h.at) >= 50*time.Millisecond {
		return 0
	}
	return int(binary.BigEndian.Uint64(h.raw) % uint64(len(c.pending)))
}

// CommitDecision shares one bounded transport call across independent
// writers. Once admitted, a caller waits until the transport releases its
// request. No single writer owns the other writers' cancellation.
func (c *vectorClient) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lane := c.stripe(r.GetStreamId(), time.Now())
	c.mu.Lock()
	p := c.pending[lane]
	if p == nil {
		p = &packet{done: make(chan struct{}), requests: make([]*v.CommitDecisionRequest, 0, c.limit)}
		c.pending[lane] = p
		p.timer = time.AfterFunc(c.wait, func() { c.flush(lane, p) })
	}
	i := len(p.requests)
	p.requests = append(p.requests, r)
	full := len(p.requests) == c.limit
	if full {
		p.timer.Stop()
		c.pending[lane] = nil
	}
	c.mu.Unlock()
	if full {
		c.send(p)
	}
	<-p.done
	if p.err != nil {
		return nil, p.err
	}
	if len(p.response.GetResults()) != len(p.requests) {
		return nil, gap()
	}
	result := p.response.GetResults()[i]
	if out := result.GetDecision(); out != nil {
		return out, nil
	}
	if f := result.GetFailure(); f != nil && f.GetCode() > 0 && f.GetCode() <= uint32(connect.CodeUnauthenticated) {
		return nil, connect.NewError(connect.Code(f.GetCode()), f.GetMessage())
	}
	return nil, gap()
}

func (c *vectorClient) flush(lane int, p *packet) {
	c.mu.Lock()
	if c.pending[lane] != p {
		c.mu.Unlock()
		return
	}
	c.pending[lane] = nil
	c.mu.Unlock()
	c.send(p)
}

func (c *vectorClient) send(p *packet) {
	defer close(p.done)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.calls.Add(1)
	p.response, p.err = c.submit.Submit(ctx, wirepb.SubmitRequest_builder{Commands: p.requests}.Build())
}
