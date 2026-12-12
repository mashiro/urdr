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
	var lost atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	if !lost.Load() || old.Version != 1 {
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
	if err != nil || again.Token != old.Token || again.Version != 1 {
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
