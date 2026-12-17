package main

import (
	"context"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func TestDecision(t *testing.T) {
	s := openService()
	s.windows.Store(new(window))
	ctx := context.Background()
	req := func(id string) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamId: "test", Command: "add", CommandId: id, Payload: []byte("one"), Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "add"}.Build()}}.Build()
	}
	var wg sync.WaitGroup
	wins := make(chan string, 2)
	for _, id := range []string{"x", "y"} {
		wg.Go(func() {
			_, err := s.CommitDecision(ctx, req(id))
			if err == nil {
				wins <- id
			} else if connect.CodeOf(err) != connect.CodeAborted {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(wins) != 1 {
		t.Fatal(len(wins))
	}
	id := <-wins
	out, err := s.CommitDecision(ctx, req(id))
	if err != nil || !out.GetReplayed() || out.GetVersion() != 1 || out.GetToken() == "" {
		t.Fatal(out, err)
	}
	r := req(id)
	r.SetPayload(nil)
	if _, err := s.CommitDecision(ctx, r); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	batch, err := s.Pull(ctx, new(v.PullRequest))
	if err != nil || len(batch.GetRecords()) != 1 || batch.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(batch, err)
	}
	check := func(want bool) {
		t.Helper()
		p, err := s.Passed(ctx, v.PassedRequest_builder{Token: out.GetToken()}.Build())
		if err != nil || p.GetPassed() != want {
			t.Fatal(p, err)
		}
	}
	check(false)
	if _, err := s.Ack(ctx, v.AckRequest_builder{GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	check(true)
	w := s.windows.Load()
	if w.ack.total.summary().N != 1 || w.commit.total.summary().N != 4 || w.commit.stamp.summary().N != 1 {
		t.Fatal(w.ack.summary(), w.commit.summary())
	}
}

func TestReplicaMode(t *testing.T) {
	for _, mode := range []string{"api", "app", "subscriber"} {
		http, consume := replicaMode(mode)
		if http != (mode != "subscriber") || consume != (mode != "api") {
			t.Fatal(mode)
		}
	}
}

type readProbe struct {
	reads, writes int
}

func (p *readProbe) ReadTransact(func(fdb.ReadTransaction) (any, error)) (any, error) {
	p.reads++
	return nil, context.Canceled
}

func (p *readProbe) Transact(func(fdb.Transaction) (any, error)) (any, error) {
	p.writes++
	return nil, context.Canceled
}

func TestReadOnly(t *testing.T) {
	db := new(readProbe)
	s := &service{db: db}
	ctx := t.Context()
	_, _ = s.LookupDecision(ctx, new(v.LookupDecisionRequest))
	_, _ = s.ReadHistory(ctx, new(v.ReadHistoryRequest))
	_, _ = s.Pull(ctx, new(v.PullRequest))
	_, _ = s.Passed(ctx, v.PassedRequest_builder{Token: position("a", 1, make([]byte, 10))}.Build())
	if db.reads != 4 || db.writes != 0 {
		t.Fatalf("read-only calls used %d reads and %d commit paths", db.reads, db.writes)
	}
}

// lostReply fails the first successful commit after it is durable.
type lostReply struct {
	*service
	lost, inject              atomic.Bool
	lookups, history, commits atomic.Int64
}

func (g *lostReply) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	g.lookups.Add(1)
	return g.service.LookupDecision(ctx, r)
}

func (g *lostReply) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	g.history.Add(1)
	return g.service.ReadHistory(ctx, r)
}

func (g *lostReply) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	g.commits.Add(1)
	if g.inject.Swap(false) {
		winner := proto.CloneOf(r)
		winner.SetCommandId("winner")
		if _, err := g.service.CommitDecision(ctx, winner); err != nil {
			return nil, err
		}
	}
	out, err := g.service.CommitDecision(ctx, r)
	if err == nil && !g.lost.Swap(true) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost response")
	}
	return out, err
}

func TestCombined(t *testing.T) {
	g := &lostReply{service: openService()}
	srv := httptest.NewServer(gatewayMux(g))
	defer srv.Close()
	app := urdr.Connect(srv.URL, srv.Client())
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	decisions := 0
	cmd := load.NewLoadServiceAddItemCommand(stream, func(c cart, ctx context.Context, r *load.AddItemRequest) ([]*load.CartEvent, error) {
		decisions++
		return c.add(ctx, r)
	})
	run := func(id string, want uint64) string {
		t.Helper()
		res, err := cmd.Execute(t.Context(), load.AddItemRequest_builder{CartId: "lost", CommandId: id, Sku: "x", Quantity: 1}.Build())
		if err != nil || res.Version != want || res.Token == "" || res.State.items != int32(want) {
			t.Fatalf("version %d got %+v %v", want, res, err)
		}
		return res.Token
	}
	first := run("a", 1)
	if g.events.Load() != 1 || !g.lost.Load() {
		t.Fatal("RPC loss after counting changed the event count")
	}
	run("b", 2)
	run("c", 3)
	if run("a", 1) != first || decisions != 3 {
		t.Fatalf("replay changed result or ran decision %d times", decisions)
	}
	// Only the two pinned replay folds should read history separately.
	if g.lookups.Load() != 5 || g.history.Load() != 2 || g.commits.Load() != 3 {
		t.Fatalf("lookup/history/commit = %d/%d/%d", g.lookups.Load(), g.history.Load(), g.commits.Load())
	}
	state, version, err := stream.StateAt(t.Context(), "lost", 0)
	if err != nil || version != 3 || state.items != 3 || g.history.Load() != 3 {
		t.Fatal(state, version, err)
	}

	// A second writer wins after the combined read. Retry must pick up
	// that event and decide again from the new version.
	g.inject.Store(true)
	run("race", 5)
	if decisions != 5 || g.conflicts.Load() != 1 || g.lookups.Load() != 7 || g.history.Load() != 3 {
		t.Fatalf("after conflict decisions/conflicts/lookup/history = %d/%d/%d/%d", decisions, g.conflicts.Load(), g.lookups.Load(), g.history.Load())
	}
}
