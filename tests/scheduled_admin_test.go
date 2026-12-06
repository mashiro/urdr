package urdr_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func TestAdminServiceListsAndCancelsScheduledCommands(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	actor := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return next(urdr.WithActor(ctx, "ops"), spec, stream)
		}
	}
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts), urdr.Interceptors(actor)))
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	at := time.Now().Add(time.Hour)
	for _, id := range []string{"bonus-1", "bonus-2"} {
		if err := f.deposit.ScheduleAt(urdr.WithActor(ctx, "app"), id, at, depositReq("1", 5)); err != nil {
			t.Fatal(err)
		}
	}

	page, err := client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if cs := page.GetCommands(); len(cs) != 1 || cs[0].GetKey() != "app/bonus-1" || cs[0].GetCommand() != "urdrtest.v1.DepositRequest" ||
		cs[0].GetActor() != "app" || cs[0].GetSize() == 0 || cs[0].GetAttempts() != 0 || !cs[0].GetNextAt().AsTime().Equal(cs[0].GetDueAt().AsTime()) {
		t.Fatalf("first page = %v, want bonus-1", cs)
	} else {
		wantJSONText(t, cs[0].GetJson(), `{"accountId": "1", "amount": "5", "commandId": ""}`)
	}
	last := page.GetCommands()[0]
	next, err := client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{
		AfterKey: last.GetKey(), AfterNextAt: last.GetNextAt(),
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if cs := next.GetCommands(); len(cs) != 1 || cs[0].GetKey() != "app/bonus-2" {
		t.Errorf("next page = %v, want bonus-2", cs)
	}
	_, err = client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{AfterKey: last.GetKey()}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)

	// An admin server that reads no account events shows no deposit.
	bare := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(bare.Close)
	other, err := adminClientAt(bare.URL).ListScheduledCommands(ctx, &urdrv1.ListScheduledCommandsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if cs := other.GetCommands(); len(cs) != 2 || cs[0].GetJson() != "" {
		t.Errorf("without AdminStreams = %v, want the commands without JSON", cs)
	}

	if _, err := client.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: "app/bonus-1"}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = client.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: "app/bonus-1"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.CancelScheduledCommand(ctx, &urdrv1.CancelScheduledCommandRequest{})
	wantCode(t, err, connect.CodeInvalidArgument)
	list, err := client.ListRequests(ctx, &urdrv1.ListRequestsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if rs := list.GetRequests(); len(rs) != 1 || rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_UNSCHEDULE || rs[0].GetName() != "app/bonus-1" ||
		rs[0].GetActor() != "ops" {
		t.Errorf("requests = %v, want the unschedule by ops", rs)
	}

	// admin.Standalone decodes it with the descriptors Run recorded.
	run(t, f.app)
	standalone := standaloneClient(t, f, admin.WithActor("cli"))
	awaitRecorded(t, standalone)
	eventually(t, "the commands are recorded", func() bool {
		app, err := standalone.GetApplication(ctx, &urdrv1.GetApplicationRequest{})
		return err == nil && len(app.GetApplication().GetCommands()) == 3
	})
	got, err := standalone.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{Command: "urdrtest.v1.DepositRequest"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if cs := got.GetCommands(); len(cs) != 1 || cs[0].GetKey() != "app/bonus-2" {
		t.Fatalf("standalone = %v, want bonus-2", cs)
	} else {
		wantJSONText(t, cs[0].GetJson(), `{"accountId": "1", "amount": "5", "commandId": ""}`)
	}
}
