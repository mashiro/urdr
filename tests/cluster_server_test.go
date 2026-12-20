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
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
	"google.golang.org/protobuf/proto"
)

func connectedApp(t *testing.T, srv *httptest.Server) *urdr.App {
	t.Helper()
	c, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return urdr.ConnectClient(c)
}

func accountServers(t *testing.T, test func(*testing.T, urdr.Cell)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { test(t, urdrtest.NewCluster("account")) })
	t.Run("postgres", func(t *testing.T) {
		c, err := postgres.NewCell(t.Context(), postgrestest.Pool(t), []string{"account"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := c.Close(); err != nil {
				t.Error(err)
			}
		})
		test(t, c)
	})
}

func TestRemoteRoundTrip(t *testing.T) { accountServers(t, testRemoteRoundTrip) }

func testRemoteRoundTrip(t *testing.T, cell urdr.Cell) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	handler := cluster.Handler(cell)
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
	app := connectedApp(t, srv)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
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
	next, err := cmd.Execute(ctx, withID(depositReq("11", 5), "two"))
	if err != nil || next.Version != 2 {
		t.Fatal(next, err)
	}
	again, err := cmd.Execute(ctx, req)
	if err != nil || again.Token != old.Token || again.Version != 1 || again.State.Balance != 7 {
		t.Fatal(again, err)
	}
	if _, err = cmd.Execute(ctx, withID(depositReq("11", 8), "one")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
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

func TestRemoteHistoryTail(t *testing.T) { accountServers(t, testRemoteHistoryTail) }

func testRemoteHistoryTail(t *testing.T, cell urdr.Cell) {
	t.Parallel()
	ctx := t.Context()
	service := cell
	seed, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*v1.DecidedEvent, 257)
	for i := range events {
		events[i] = v1.DecidedEvent_builder{EventCase: "deposited", Data: seed}.Build()
	}
	commit := func(expected uint64, id string, batch []*v1.DecidedEvent) {
		_, err := service.CommitDecision(ctx, v1.CommitDecisionRequest_builder{StreamType: "account", StreamId: "11", Command: "seed", CommandId: id, ExpectedVersion: expected, Events: batch}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	commit(0, "initial", events[:256])
	commit(256, "tail", events[256:])
	var reads atomic.Int32
	h := cluster.Handler(service)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reads.Add(1); h.ServeHTTP(w, r) }))
	defer srv.Close()
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](connectedApp(t, srv), "account")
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

func TestRemoteMetadataPropagation(t *testing.T) { accountServers(t, testRemoteMetadataPropagation) }

func testRemoteMetadataPropagation(t *testing.T, cell urdr.Cell) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	srv := httptest.NewServer(cluster.Handler(cell))
	defer srv.Close()

	app := connectedApp(t, srv)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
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
		client := connectedApp(t, srv)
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

	if assertDelivery("live-meta") == "" {
		t.Fatal("empty effect key")
	}

}
