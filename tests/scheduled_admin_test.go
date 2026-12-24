package urdr_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestAdminServiceListsAndCancelsScheduledCommands(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := operatorClient(t, f.app, urdr.AdminStreams(f.accounts))
	at := time.Now().Add(time.Hour)
	for i, id := range []string{"bonus-1", "bonus-2"} {
		if _, err := scheduleNew(urdr.WithActor(ctx, "app"), f.deposit, id, at.Add(time.Duration(i)*time.Second), depositReq("1", 5)); err != nil {
			t.Fatal(err)
		}
	}

	page, err := client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if cs := page.GetCommands(); len(cs) != 1 || cs[0].GetTimerId() != "bonus-1" || cs[0].GetCommand() != "urdrtest.v1.DepositRequest" ||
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
	if cs := next.GetCommands(); len(cs) != 1 || cs[0].GetTimerId() != "bonus-2" {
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

	if _, err := client.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: last.GetKey()}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = client.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: last.GetKey()}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.CancelScheduledCommand(ctx, &urdrv1.CancelScheduledCommandRequest{})
	wantCode(t, err, connect.CodeInvalidArgument)
	list, err := client.ListRequests(ctx, &urdrv1.ListRequestsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if rs := list.GetRequests(); len(rs) != 1 || rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_UNSCHEDULE || rs[0].GetName() != last.GetKey() ||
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
	if cs := got.GetCommands(); len(cs) != 1 || cs[0].GetTimerId() != "bonus-2" {
		t.Fatalf("standalone = %v, want bonus-2", cs)
	} else {
		wantJSONText(t, cs[0].GetJson(), `{"accountId": "1", "amount": "5", "commandId": ""}`)
	}
}
