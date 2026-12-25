package urdr_test

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/ops"
)

func adminClient(t *testing.T, f *fixture) urdrv1connect.AdminServiceClient {
	t.Helper()
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
}

func TestStatusReportsHowFarReactorsAre(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := f.unluckyLedger(t)

	deposits(t, f, 1, 13, 2)
	// Not running yet: everything is behind.
	s, err := ops.ReadStatus(ctx, f.app)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Groups) != 1 || s.Groups[0].Behind != 3 || s.Groups[0].Lag <= 0 {
		t.Fatalf("status = %+v, want the ledger 3 events behind", s)
	}
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("Check() = %v before anything stopped", err)
	}

	run(t, f.app)
	eventually(t, "the observer stops", func() bool { return ledger.Err() != nil })
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("retrying group blocked commands: %v", err)
	}
	s, err = ops.ReadStatus(ctx, f.app)
	if err != nil {
		t.Fatal(err)
	}
	if p := s.Groups[0]; (p.Behind < 2 || p.Behind > 3) || p.Err == nil {
		t.Errorf("progress = %+v, want the failing event and its suffix still pending", p)
	}
}

func TestAdminServiceOperatesTheApplication(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := f.skippableLedger(t)
	run(t, f.app)
	client := adminClient(t, f)

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the observer stops", func() bool { return ledger.Err() != nil })
	status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if p := status.GetReactors()[0]; p.GetName() != "ledger" || p.GetError() == "" || (p.GetBehind() < 2 || p.GetBehind() > 3) {
		t.Errorf("status = %v", status)
	}

	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	requests, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := requests.GetRequests(); len(rs) != 1 || rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED || rs[0].GetError() == "" {
		t.Fatalf("requests = %v, want the skip with its error", rs)
	}
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d, want 2", got)
	}

	page, err := client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1", After: 1, Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if len(page.GetEvents()) != 1 || page.GetEvents()[0].GetEvent().GetVersion() != 2 {
		t.Errorf("page = %v, want version 2", page)
	}
	_, err = client.ResumeReactor(ctx, urdrv1.ResumeReactorRequest_builder{Name: "nothing"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "secret"}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
