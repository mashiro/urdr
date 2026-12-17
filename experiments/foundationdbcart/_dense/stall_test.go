//go:build densesystem

package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type stalledPull struct {
	*gateway
	committed chan *v.PullResponse
}

func (s stalledPull) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	out, e := s.gateway.Pull(ctx, r)
	if e != nil {
		return nil, e
	}
	s.committed <- out
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestStampedStalledPull loses a response after FDB committed the grant.
// A waiting worker must make progress elsewhere before lease takeover.
func TestStampedStalledPull(t *testing.T) {
	t.Setenv("ROLE", "subscriber")
	t.Setenv("FDB_PULL_GATE", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("OTEL_SDK_DISABLED", "true")
	a, b := pair(t, 2)
	now := time.Now()
	a.now = func() time.Time { return now }
	b.now = a.now
	ctx, cancel := context.WithTimeout(t.Context(), lease)
	defer cancel()
	var ids [2]string
	for i := 0; ids[0] == "" || ids[1] == ""; i++ {
		id := fmt.Sprint(i)
		ids[a.shard(id)] = id
	}
	for _, id := range ids {
		if _, e := a.CommitDecision(ctx, decision(id, "once", 0, 1)); e != nil {
			t.Fatal(e)
		}
	}
	if e := a.auditLog(); e != nil {
		t.Fatal(e)
	}
	const name = "test"
	a.turns.Store(name, new(atomic.Uint64))
	blocked := stalledPull{a, make(chan *v.PullResponse, 1)}
	slow := httptest.NewServer(handler(blocked))
	defer slow.Close()
	healthy := httptest.NewServer(handler(b))
	defer healthy.Close()
	url, client := capacityClient(slow.URL + "," + healthy.URL)
	if client.Timeout <= 0 || client.Timeout >= lease/2 {
		t.Fatal("unbounded subscriber RPC", client.Timeout)
	}
	rpc := urdrv1connect.NewClusterServiceClient(connect.NewClient(connecthttp.NewTransport(client, url)))
	pull := v.PullRequest_builder{Subscriber: name}.Build()
	failed := make(chan error, 1)
	go func() { _, e := rpc.Pull(ctx, pull); failed <- e }()
	var lost *v.PullResponse
	select {
	case lost = <-blocked.committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	next, e := rpc.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
	if err := <-failed; err == nil || ctx.Err() != nil {
		t.Fatal(err, ctx.Err())
	}
	if e != nil || len(next.GetRecords()) != 1 || next.GetRecords()[0].GetStreamId() != ids[0] {
		t.Fatal(next, e)
	}
	ack := func(p *v.PullResponse) error {
		_, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: p.GetGrantId()}.Build())
		return err
	}
	if e = ack(next); e != nil {
		t.Fatal(e)
	}
	if out, e := b.Pull(ctx, pull); e != nil || out.GetGrantId() != "" {
		t.Fatal("early takeover", out, e)
	}
	b.now = func() time.Time { return now.Add(lease + skew) }
	replay, e := b.Pull(ctx, pull)
	if e != nil || len(replay.GetRecords()) != 1 || replay.GetRecords()[0].GetPosition() != lost.GetRecords()[0].GetPosition() || replay.GetGrantId() == lost.GetGrantId() {
		t.Fatal(replay, e)
	}
	if ack(lost) == nil || ack(replay) != nil {
		t.Fatal("wrong grant accepted")
	}
}
