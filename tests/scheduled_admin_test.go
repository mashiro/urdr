package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
)

func TestTheStoreListsAndCancelsScheduledCommands(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	for i, key := range []string{"b", "a", "c"} {
		err := s.Schedule(ctx, nil, store.Scheduled{Key: key, Command: "x.v1.Do", Data: []byte(key), Due: at.Add(time.Duration(i%2) * time.Minute),
			Origin: store.Origin{CausedBy: 7, CorrelationID: "corr", Actor: "app"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Schedule(ctx, nil, store.Scheduled{Key: "d", Command: "x.v1.Other", Data: []byte{}, Due: at}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutOff(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	keys := func(f store.ScheduleFilter) []string {
		t.Helper()
		got, err := s.Schedules(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, sc := range got {
			out = append(out, sc.Key)
		}
		return out
	}

	all, err := s.Schedules(ctx, store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	// Due at, then by key; c was put off, to a second from now.
	if len(all) != 4 || all[0].Key != "c" || all[1].Key != "b" || all[2].Key != "d" || all[3].Key != "a" {
		t.Fatalf("schedules = %+v, want c (put off), b, d, a", all)
	}
	if c := all[0]; c.Attempts != 1 || !c.Due.Equal(at) || c.Next.After(time.Now().Add(time.Minute)) || string(c.Data) != "c" ||
		c.Origin.CausedBy != 7 || c.Origin.CorrelationID != "corr" || c.Origin.Actor != "app" {
		t.Errorf("c = %+v", c)
	}
	if b := all[1]; b.Attempts != 0 || !b.Next.Equal(at) || !b.Due.Equal(at) {
		t.Errorf("b = %+v, want due and next at %v", b, at)
	}
	if got := keys(store.ScheduleFilter{Command: "x.v1.Do", Limit: 2}); len(got) != 2 || got[0] != "c" || got[1] != "b" {
		t.Errorf("first page of x.v1.Do = %v, want c, b", got)
	}
	if got := keys(store.ScheduleFilter{After: all[1]}); len(got) != 2 || got[0] != "d" || got[1] != "a" {
		t.Errorf("after b = %v, want d, a", got)
	}

	if err := s.CancelScheduled(ctx, "b", "ops"); err != nil {
		t.Fatal(err)
	}
	if err := s.CancelScheduled(ctx, "b", "ops"); !errors.Is(err, store.ErrNotScheduled) {
		t.Errorf("canceling again = %v, want ErrNotScheduled", err)
	}
	if got := keys(store.ScheduleFilter{}); len(got) != 3 {
		t.Errorf("schedules = %v after canceling b", got)
	}
	rs, err := s.Requests(ctx, store.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != store.RequestUnschedule || rs[0].Name != "b" || rs[0].Actor != "ops" ||
		rs[0].State != store.RequestSucceeded {
		t.Errorf("requests = %+v, %v; want the unschedule of b by ops", rs, err)
	}
}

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

	// urdr admin decodes it with the descriptors Run recorded.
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
