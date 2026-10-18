package urdr_test

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func adminClient(t *testing.T, f *fixture) urdrv1connect.AdminServiceClient {
	t.Helper()
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
}

func TestStatusReportsHowFarProjectionsAre(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)

	deposits(t, f, 1, 13, 2)
	// Not running yet: everything is behind.
	s, err := f.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Projections) != 1 || s.Projections[0].Behind != 3 || s.Projections[0].Lag <= 0 {
		t.Fatalf("status = %+v, want the ledger 3 events behind", s)
	}
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("Check() = %v before anything stopped", err)
	}

	run(t, f.app)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	wantCode(t, f.app.Check(ctx), connect.CodeUnavailable)
	s, err = f.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if p := s.Projections[0]; p.Behind != 2 || p.Err == nil {
		t.Errorf("progress = %+v, want 2 behind and stopped", p)
	}
}

func TestAdminServiceOperatesTheApplication(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := adminClient(t, f)

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if p := status.GetProjections()[0]; p.GetName() != "ledger" || p.GetError() == "" || p.GetBehind() != 2 {
		t.Errorf("status = %v", status)
	}

	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	skipped, err := client.ListSkippedEvents(ctx, urdrv1.ListSkippedEventsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped.GetEvents()) != 1 {
		t.Fatalf("skipped = %v", skipped)
	}
	failing, err := client.RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{
		Name: "ledger", Position: skipped.GetEvents()[0].GetPosition()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r := awaitRequest(t, client, failing.GetRequestId()); r.GetState() != urdrv1.RequestState_REQUEST_STATE_FAILED || r.GetError() == "" {
		t.Errorf("request = %v, want it failed on the event", r)
	}
	u.fixed.Store(true)
	retried, err := client.RetrySkippedEvent(ctx, urdrv1.RetrySkippedEventRequest_builder{
		Name: "ledger", Position: skipped.GetEvents()[0].GetPosition()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantSucceeded(t, client, retried.GetRequestId())
	rebuilt, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantSucceeded(t, client, rebuilt.GetRequestId())
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3", got)
	}

	page, err := client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1", After: 1, Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if len(page.GetEvents()) != 1 || page.GetEvents()[0].GetEvent().GetVersion() != 2 {
		t.Errorf("page = %v, want version 2", page)
	}
	_, err = client.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "nothing"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "secret"}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
