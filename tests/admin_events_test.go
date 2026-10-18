package urdr_test

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"connectrpc.com/connect/v2"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// wantJSON fails the test unless the event's json is want's JSON.
func wantJSON(t *testing.T, e *urdrv1.AdminEvent, want string) {
	t.Helper()
	var got, w any
	if err := json.Unmarshal([]byte(e.GetJson()), &got); err != nil {
		t.Fatalf("json %q: %v", e.GetJson(), err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, w) || !e.GetUpcast() {
		t.Errorf("event %v, want json %s, upcast", e, want)
	}
}

func versions(events []*urdrv1.AdminEvent) []uint64 {
	var out []uint64
	for _, e := range events {
		out = append(out, e.GetEvent().GetVersion())
	}
	return out
}

func TestAdminServiceReadsTheEventsAsJSON(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	last := deposits(t, f, 1, 2, 3, 4)

	got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: last.Position}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if e := got.GetEvent().GetEvent(); e.GetPosition() != last.Position || e.GetStreamId() != "1" || e.GetVersion() != 4 {
		t.Errorf("event = %v", got)
	}
	wantJSON(t, got.GetEvent(), `{"deposited": {"amount": "4"}}`)
	_, err = client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: last.Position + 1}.Build())
	wantCode(t, err, connect.CodeNotFound)

	for _, tt := range []struct {
		name string
		req  *urdrv1.ReadStreamRequest_builder
		want []uint64
	}{
		{"oldest", &urdrv1.ReadStreamRequest_builder{Limit: 2}, []uint64{1, 2}},
		{"newest", &urdrv1.ReadStreamRequest_builder{Newest: true, Limit: 2}, []uint64{4, 3}},
		{"before", &urdrv1.ReadStreamRequest_builder{Before: 4}, []uint64{1, 2, 3}},
		{"newest before", &urdrv1.ReadStreamRequest_builder{Newest: true, Before: 3, Limit: 1}, []uint64{2}},
		{"between", &urdrv1.ReadStreamRequest_builder{After: 1, Before: 4}, []uint64{2, 3}},
	} {
		tt.req.StreamType, tt.req.StreamId = "account", "1"
		page, err := client.ReadStream(ctx, tt.req.Build())
		if err != nil {
			t.Fatal(err)
		}
		if got := versions(page.GetEvents()); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: versions %v, want %v", tt.name, got, tt.want)
		}
	}
	page, err := client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1", Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantJSON(t, page.GetEvents()[0], `{"deposited": {"amount": "1"}}`)
}

func TestAdminServiceGivesNoJSONForACaseTheUnionDoesNotHave(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	last := deposits(t, f, 1)
	// As if a newer process appended an event of case 99 (= 1).
	unknown := fmt.Sprintf(`UPDATE urdr_events SET data = '\x980601'::bytea WHERE position = %d`, last.Position)
	if os.Getenv("URDR_TEST_STORE") == "sqlite" {
		unknown = fmt.Sprintf(`UPDATE urdr_events SET data = X'980601' WHERE position = %d`, last.Position)
	}
	if _, err := f.db.ExecContext(ctx, unknown); err != nil {
		t.Fatal(err)
	}
	got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: last.Position}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if e := got.GetEvent(); e.GetJson() != "" || string(e.GetEvent().GetEvent().GetValue()) != "\x98\x06\x01" {
		t.Errorf("event = %v, want no json and the event's bytes", e)
	}
}

func TestAdminServiceReadsNoEventOfADeletedStream(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	last := deposits(t, f, 1)
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	_, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: last.Position}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
