package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"google.golang.org/protobuf/proto"
)

func TestRemoteRoundTrip(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	c := accountCluster(t, dir, map[string]*postgres.Store{"a": a})
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	handler := cluster.Handler(c, reg)
	var lost, interrupted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if lost.Load() && strings.HasSuffix(r.URL.Path, "/ReadHistory") && interrupted.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/CommitDecision") && lost.CompareAndSwap(false, true) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, r)
			if response.Code != 200 {
				t.Errorf("commit returned %d", response.Code)
			}
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	app := urdr.Connect(srv.URL, srv.Client())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId))
	req := withID(depositReq("11", 7), "one")
	old, err := cmd.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !lost.Load() || !interrupted.Load() || old.Version != 1 || old.State.Balance != 7 {
		t.Fatal("lost response was not recovered")
	}
	rpc := urdrv1connect.NewClusterServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	pull := v1.PullRequest_builder{Subscriber: "fenced"}.Build()
	grant, err := rpc.Pull(ctx, pull)
	if err != nil || len(grant.GetRecords()) != 1 {
		t.Fatal(grant, err)
	}
	if _, err = dir.Pool().Exec(ctx, "UPDATE urdr_grants SET expires=now() WHERE subscriber='fenced'"); err != nil {
		t.Fatal(err)
	}
	if _, err = rpc.Ack(ctx, v1.AckRequest_builder{Subscriber: "fenced", GrantId: grant.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	replacement, err := rpc.Pull(ctx, pull)
	if err != nil || replacement.GetGrantId() == grant.GetGrantId() || len(replacement.GetRecords()) != 1 || replacement.GetRecords()[0].GetPosition() != old.Token {
		t.Fatal(replacement, err)
	}
	if err = reg.Add(ctx, "b", "DB_B"); err != nil {
		t.Fatal(err)
	}
	if err = c.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err = c.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := cmd.Execute(ctx, withID(depositReq("11", 5), "two"))
	if err != nil || next.Version != 2 {
		t.Fatal(next, err)
	}
	if err = reg.Remove(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := reg.Archive(ctx, "b", b)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err = c.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := cmd.Execute(ctx, req)
	if err != nil || again.Token != old.Token || again.Version != 1 || again.State.Balance != 7 {
		t.Fatal(again, err)
	}
	if _, err = cmd.Execute(ctx, withID(depositReq("11", 8), "one")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	if err = reg.Remove(ctx, "a"); err == nil {
		t.Fatal("removed final member")
	}
	r := urdr.NewReactor(app, "audit")
	seen := make(chan string, 4)
	urdr.Observe(r, accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error { seen <- d.Position; return nil })
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); app.Run(run) }()
	defer func() { stop(); <-done }()
	for _, token := range []string{old.Token, next.Token} {
		if err = r.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 2 {
		t.Fatal(len(seen))
	}
}

func TestRemoteHistoryTail(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	c := accountCluster(t, dir, map[string]*postgres.Store{"a": a})
	service := cluster.NewService(c, nil)
	seed, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*v1.DecidedEvent, 257)
	for i := range events {
		events[i] = v1.DecidedEvent_builder{EventCase: "deposited", Data: seed}.Build()
	}
	commit := func(expected uint64, id string, batch []*v1.DecidedEvent) {
		_, err := service.CommitDecision(ctx, v1.CommitDecisionRequest_builder{StreamId: "11", Command: "seed", CommandId: id, ExpectedVersion: expected, Events: batch}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	commit(0, "initial", events)
	var reads atomic.Int32
	h := cluster.Handler(c, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reads.Add(1); h.ServeHTTP(w, r) }))
	defer srv.Close()
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](urdr.Connect(srv.URL, srv.Client()), "account")
	accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent {
		d := e.GetDeposited()
		d.SetAmount(d.GetAmount() + 1)
		return e
	})
	check := func(at, want uint64) {
		got, v, err := accounts.StateAt(ctx, "11", at)
		if err != nil || v != want || got.Balance != 2*int64(want) {
			t.Fatal(got, v, err)
		}
	}
	check(0, 257)
	reads.Store(0)
	commit(257, "peer", events[:1])
	check(0, 258)
	check(0, 258)
	if n := reads.Load(); n != 2 {
		t.Errorf("want one validated tail request per read, got %d", n)
	}
	check(1, 1)
	srv.Close()
	if _, _, err := accounts.StateAt(ctx, "11", 0); err == nil {
		t.Fatal("served cached state without a live owner")
	}
}

// A committed effect can survive shutdown without its Ack. A replacement
// must see the original receipt key and can then advance the cursor.
func TestRemoteWorkersRedeliverAfterShutdown(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir, db := postgrestest.Open(t), postgrestest.Open(t)
	c := accountCluster(t, dir, map[string]*postgres.Store{"a": db})
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(cluster.Handler(c, reg))
	defer srv.Close()
	app := urdr.Connect(srv.URL, srv.Client())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	out, err := cmd.Execute(ctx, depositReq("11", 7))
	if err != nil {
		t.Fatal(err)
	}
	receipts := postgrestest.Pool(t)
	if _, err = receipts.Exec(ctx, "CREATE TABLE applied (position text PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	subscribe := func(first bool) (*urdr.Reactor, func()) {
		client := urdr.Connect(srv.URL, srv.Client())
		stream := urdr.NewStream[Account, *testv1.AccountEvent](client, "account")
		r := urdr.NewReactor(client, "reports", urdr.WithWorkers(2))
		committed := make(chan struct{}, 1)
		urdr.Observe(r, stream, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
			tag, err := receipts.Exec(ctx, "INSERT INTO applied VALUES ($1) ON CONFLICT DO NOTHING", d.Position)
			if err != nil {
				t.Errorf("apply: %v", err)
				return err
			}
			if d.Position != out.Token || (tag.RowsAffected() == 1) != first {
				t.Errorf("unexpected receipt %q inserted %d", d.Position, tag.RowsAffected())
			}
			if first {
				committed <- struct{}{}
				<-ctx.Done()
			}
			return nil
		})
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); client.Run(run) }()
		if first {
			select {
			case <-committed:
			case <-ctx.Done():
				stop()
				<-done
				t.Fatal(ctx.Err())
			}
		}
		return r, func() { stop(); <-done }
	}
	_, stop := subscribe(true)
	stop()
	tag, err := dir.Pool().Exec(ctx, "UPDATE urdr_grants SET expires=now() WHERE subscriber='reports' AND ack=0 AND grant_id IS NOT NULL")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal(tag, err)
	}
	r, stop := subscribe(false)
	defer stop()
	if err := r.Await(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
}

func TestRemoteMetadataPropagation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	c := accountCluster(t, dir, map[string]*postgres.Store{"a": a})
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(cluster.Handler(c, reg))
	defer srv.Close()

	app := urdr.Connect(srv.URL, srv.Client())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId))

	cmdCtx := urdr.WithActor(urdr.WithCorrelationID(ctx, "corr-42"), "alice")
	out, err := cmd.Execute(cmdCtx, withID(depositReq("meta-1", 10), "cmd-meta-1"))
	if err != nil {
		t.Fatal(err)
	}

	assertDelivery := func(subName string) string {
		t.Helper()
		client := urdr.Connect(srv.URL, srv.Client())
		stream := urdr.NewStream[Account, *testv1.AccountEvent](client, "account")
		r := urdr.NewReactor(client, subName)
		gotCh := make(chan urdr.Delivery[*testv1.AccountEvent], 1)
		urdr.Observe(r, stream, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
			select {
			case gotCh <- d:
			default:
			}
			return nil
		})
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); client.Run(runCtx) }()
		defer func() { stop(); <-done }()
		if err := r.Await(ctx, out.Token); err != nil {
			t.Fatal(err)
		}
		d := <-gotCh
		if d.Metadata.Actor != "alice" {
			t.Errorf("%s: actor = %q, want alice", subName, d.Metadata.Actor)
		}
		if d.Metadata.CorrelationID != "corr-42" {
			t.Errorf("%s: correlation_id = %q, want corr-42", subName, d.Metadata.CorrelationID)
		}
		if d.Metadata.RunID == "" {
			t.Errorf("%s: run_id is empty, want non-empty", subName)
		}
		if d.Metadata.Command == "" {
			t.Errorf("%s: command is empty, want non-empty", subName)
		}
		return d.IdempotencyKey("charge")
	}

	liveKey := assertDelivery("live-meta")

	// Archive member a and verify metadata and IdempotencyKey survive archival.
	if err := reg.Add(ctx, "b", "DB_B"); err != nil {
		t.Fatal(err)
	}
	if err := c.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reg.Remove(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := reg.Archive(ctx, "a", a)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	archKey := assertDelivery("arch-meta")
	if archKey != liveKey {
		t.Errorf("archived IdempotencyKey = %q, want %q", archKey, liveKey)
	}
}
