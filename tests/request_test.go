package urdr_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// operatorClient serves the admin API with an interceptor that identifies the operator.
func operatorClient(t *testing.T, app *urdr.App, opts ...urdr.AdminOption) urdrv1connect.AdminServiceClient {
	t.Helper()
	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(app.AdminHandler(append(opts, urdr.Interceptors(actor))...))
	t.Cleanup(srv.Close)
	return clientWith(srv.Client(), srv.URL)
}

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

func TestARetryWhoseHandlerFindsNothingFails(t *testing.T) {
	accountApps(t, testARetryWhoseHandlerFindsNothingFails)
}
func testARetryWhoseHandlerFindsNothingFails(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error {
		return connect.Errorf(connect.CodeNotFound, "no such row")
	})
	f.migrate(t)
	run(t, f.app)
	client := adminClient(t, f)
	res := deposits(t, f, 1)
	eventually(t, "the observer stops", func() bool { return ledger.Err() != nil })
	if err := ledger.SkipFailed(ctx, ""); err != nil {
		t.Fatal(err)
	}
	retried, err := client.RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{Name: "ledger", EventKey: res.Token}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, client, retried.GetRequestId()); r.GetState() != urdrv1.RequestState_REQUEST_STATE_FAILED {
		t.Errorf("request = %v, want it failed", r)
	}
}
