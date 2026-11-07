package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// awaitRequest waits until the request finished or expired.
func awaitRequest(t *testing.T, client urdrv1connect.AdminServiceClient, id uint64) *urdrv1.Request {
	t.Helper()
	var r *urdrv1.Request
	eventually(t, "the request finishes", func() bool {
		res, err := client.GetRequest(awaitCtx(t), urdrv1.GetRequestRequest_builder{Id: id}.Build())
		if err != nil {
			t.Fatal(err)
		}
		r = res.GetRequest()
		return r.GetState() != urdrv1.RequestState_REQUEST_STATE_PENDING && r.GetState() != urdrv1.RequestState_REQUEST_STATE_RUNNING
	})
	return r
}

// wantSucceeded waits until the request finished, and fails the test
// unless it succeeded.
func wantSucceeded(t *testing.T, client urdrv1connect.AdminServiceClient, id uint64) {
	t.Helper()
	if r := awaitRequest(t, client, id); r.GetState() != urdrv1.RequestState_REQUEST_STATE_SUCCEEDED || r.GetFinishedAt() == nil {
		t.Fatalf("request = %v, want it succeeded", r)
	}
}

func TestARequestRunsInTheProcessRunningTheProjection(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)
	// This process serves the admin server and runs nothing; the other
	// runs the projection.
	run(t, f.app, urdr.Only())
	other := urdr.New(f.another())
	otherAccounts := urdr.NewStream[Account, *testv1.AccountEvent](other, "account")
	otherLedger := urdr.NewBackground(other, "ledger", urdr.WithReset(resetLedger))
	urdr.On(otherLedger, otherAccounts, projectLedger)
	run(t, other)

	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(f.app.AdminHandler(urdr.Interceptors(actor)))
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))

	last := deposits(t, f, 1, 2)
	if err := otherLedger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `DELETE FROM ledger`); err != nil {
		t.Fatal(err)
	}
	res, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantSucceeded(t, client, res.GetRequestId())
	if err := otherLedger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d after rebuilding, want 2", got)
	}

	list, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := list.GetRequests(); len(rs) != 1 || rs[0].GetId() != res.GetRequestId() || rs[0].GetActor() != "ops" ||
		rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_REBUILD {
		t.Errorf("requests = %v, want the rebuild by ops", rs)
	}
}

func TestARequestNoProcessRunsCanBeCanceled(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, projectLedger)
	urdr.NewBackground(f.app, "fixed")
	f.migrate(t, ledgerTable)
	run(t, f.app, urdr.Only())
	client := adminClient(t, f)

	first, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CancelRequest(ctx, urdrv1.CancelRequestRequest_builder{Id: first.GetRequestId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, client, first.GetRequestId()); r.GetState() != urdrv1.RequestState_REQUEST_STATE_CANCELED {
		t.Errorf("request = %v, want it canceled", r)
	}
	_, err = client.CancelRequest(ctx, urdrv1.CancelRequestRequest_builder{Id: first.GetRequestId()}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	_, err = client.CancelRequest(ctx, urdrv1.CancelRequestRequest_builder{Id: 999}.Build())
	wantCode(t, err, connect.CodeNotFound)

	// Newest first, a page at a time.
	page, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := page.GetRequests(); len(rs) != 1 || rs[0].GetId() != second.GetRequestId() || rs[0].GetState() != urdrv1.RequestState_REQUEST_STATE_PENDING {
		t.Fatalf("first page = %v, want the pending second request", rs)
	}
	page, err = client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Before: second.GetRequestId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := page.GetRequests(); len(rs) != 1 || rs[0].GetId() != first.GetRequestId() {
		t.Errorf("next page = %v, want the first request", rs)
	}
	open, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Open: true}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := open.GetRequests(); len(rs) != 1 || rs[0].GetId() != second.GetRequestId() {
		t.Errorf("open requests = %v, want the pending second request", rs)
	}

	// What cannot run is refused rather than requested.
	_, err = client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "nothing"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "fixed"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	_, err = client.RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{Name: "ledger", Position: 1}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: 1 << 40}.Build())
	wantCode(t, err, connect.CodeNotFound)
}

func TestAnInlineProjectionIsRebuiltByAnyProcessRunning(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	rebuilt := make(chan struct{}, 1)
	urdr.On(urdr.NewInline(f.app, "totals", urdr.WithReset(func(context.Context, *sql.Tx) error {
		rebuilt <- struct{}{}
		return nil
	})), f.accounts, func(context.Context, *sql.Tx, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	f.migrate(t)
	run(t, f.app, urdr.Only())
	client := adminClient(t, f)
	res, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "totals"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantSucceeded(t, client, res.GetRequestId())
	select {
	case <-rebuilt:
	default:
		t.Error("the inline projection was not reset")
	}
}

func TestTheStoreClaimsARequestOnce(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s, other := f.another(), f.another()
	a, err := s.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Request(ctx, store.Request{Kind: store.RequestRetry, Name: "p", Position: 7, Actor: "ops"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "q"}); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimRequests(ctx, []string{"p"}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 2 || claimed[0].ID != a || claimed[1].ID != b || claimed[1].Position != 7 || claimed[1].Actor != "ops" ||
		claimed[0].State != store.RequestRunning {
		t.Fatalf("claimed = %+v, want p's requests, oldest first, running", claimed)
	}
	if again, err := other.ClaimRequests(ctx, []string{"p"}, 10); err != nil || len(again) != 0 {
		t.Errorf("claiming again = %+v, %v; want nothing", again, err)
	}
	if err := s.ExtendRequest(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRequest(ctx, a, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRequest(ctx, b, "down"); err != nil {
		t.Fatal(err)
	}
	if err := s.CancelRequest(ctx, a); !errors.Is(err, store.ErrNotPending) {
		t.Errorf("canceling a finished request = %v, want ErrNotPending", err)
	}
	rs, err := s.Requests(ctx, store.RequestFilter{Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 2 || rs[0].State != store.RequestFailed || rs[0].Error != "down" || rs[1].State != store.RequestSucceeded || rs[1].FinishedAt.IsZero() {
		t.Errorf("requests = %+v, want the retry failed and the rebuild succeeded", rs)
	}

	// Purging keeps what has not finished.
	if err := s.PurgeRequests(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if rs, err := s.Requests(ctx, store.RequestFilter{}); err != nil || len(rs) != 1 || rs[0].Name != "q" || rs[0].State != store.RequestPending {
		t.Errorf("requests after purging = %+v, %v; want q's, pending", rs, err)
	}
}

func TestARetryWhoseHandlerFindsNothingFails(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(context.Context, *sql.Tx, urdr.Envelope[*testv1.AccountEvent]) error {
		return connect.Errorf(connect.CodeNotFound, "no such row")
	})
	f.migrate(t)
	run(t, f.app)
	client := adminClient(t, f)
	res := deposits(t, f, 1)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	retried, err := client.RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{Name: "ledger", Position: res.Position}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, client, retried.GetRequestId()); r.GetState() != urdrv1.RequestState_REQUEST_STATE_FAILED {
		t.Errorf("request = %v, want it failed", r)
	}
}

func TestARequestWhoseProcessesStopExpires(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	id, err := s.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	// As if the process running it stopped: its claim runs out.
	lapse := `UPDATE urdr_requests SET claimed_until = now() - interval '1 second'`
	if os.Getenv("URDR_TEST_STORE") == "sqlite" {
		lapse = `UPDATE urdr_requests SET claimed_until = 0`
	}
	for i := range store.RequestClaims {
		claimed, err := s.ClaimRequests(ctx, []string{"p"}, 1)
		if err != nil || len(claimed) != 1 || claimed[0].ID != id {
			t.Fatalf("claim %d = %+v, %v; want the request", i+1, claimed, err)
		}
		if _, err := f.db.ExecContext(ctx, lapse); err != nil {
			t.Fatal(err)
		}
	}
	if claimed, err := s.ClaimRequests(ctx, []string{"p"}, 1); err != nil || len(claimed) != 0 {
		t.Errorf("claiming once more = %+v, %v; want nothing", claimed, err)
	}
	if rs, err := s.Requests(ctx, store.RequestFilter{ID: id}); err != nil || len(rs) != 1 || rs[0].State != store.RequestExpired {
		t.Errorf("request = %+v, %v; want it expired", rs, err)
	}
	if rs, err := s.Requests(ctx, store.RequestFilter{Open: true}); err != nil || len(rs) != 0 {
		t.Errorf("open requests = %+v, %v; want none", rs, err)
	}
	if err := s.CancelRequest(ctx, id); !errors.Is(err, store.ErrNotPending) {
		t.Errorf("CancelRequest = %v, want ErrNotPending", err)
	}
}

func TestResumesAndSkipsAreInTheRequests(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(f.app.AdminHandler(urdr.Interceptors(actor)))
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))

	deposits(t, f, 1)
	thirteen := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if _, err := client.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "ledger"}.Build()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the projection stops again", func() bool { return ledger.Err() != nil })
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", Position: thirteen.Position}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	_, err := client.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)

	list, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	rs := list.GetRequests()
	if len(rs) != 2 {
		t.Fatalf("requests = %v, want the skip and the resume", rs)
	}
	for i, kind := range []urdrv1.RequestKind{urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED, urdrv1.RequestKind_REQUEST_KIND_RESUME} {
		if r := rs[i]; r.GetKind() != kind || r.GetPosition() != thirteen.Position || r.GetActor() != "ops" ||
			r.GetState() != urdrv1.RequestState_REQUEST_STATE_SUCCEEDED || r.GetFinishedAt() == nil {
			t.Errorf("request %d = %v, want a %v of the event at %d by ops, succeeded", i, r, kind, thirteen.Position)
		}
	}
	if open, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Open: true}.Build()); err != nil || len(open.GetRequests()) != 0 {
		t.Errorf("open requests = %v, %v; want none", open.GetRequests(), err)
	}
}

func TestAnOlderProcessLeavesARequestToTheCurrentVersion(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	old, _ := depositsApp(t, f, newBackground, false)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, old)
	// The next version's process serves the admin server and runs nothing.
	app, _ := depositsApp(t, f, newBackground, true)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, app, urdr.Only())
	srv := httptest.NewServer(app.AdminHandler())
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	res, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "deposits"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	state := func() urdrv1.RequestState {
		r, err := client.GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: res.GetRequestId()}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return r.GetRequest().GetState()
	}
	// The older process claims it, and leaves it unfinished.
	eventually(t, "the older process claims the request", func() bool { return state() != urdrv1.RequestState_REQUEST_STATE_PENDING })
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	<-short.Done()
	if s := state(); s != urdrv1.RequestState_REQUEST_STATE_RUNNING {
		t.Errorf("request is %v, want it left running until its claim runs out", s)
	}
}
