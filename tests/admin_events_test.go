package urdr_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// wantJSON fails the test unless the event's json is want's JSON, upcast
// or not.
func wantJSON(t *testing.T, e *urdrv1.AdminEvent, want string, upcast bool) {
	t.Helper()
	wantJSONText(t, e.GetJson(), want)
	if e.GetUpcast() != upcast {
		t.Errorf("event %v, want upcast %v", e, upcast)
	}
}

// wantJSONText fails the test unless the JSON is the same as want, parsed:
// protojson varies its spacing on purpose.
func wantJSONText(t *testing.T, got, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("json %q: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("json %s, want %s", got, want)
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
	accountApps(t, testAdminServiceReadsTheEventsAsJSON)
}

func testAdminServiceReadsTheEventsAsJSON(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	last := deposits(t, f, 1, 2, 3, 4)

	got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{EventKey: last.Token}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if e := got.GetEvent().GetEvent(); e.GetEventKey() != last.Token || e.GetStreamId() != "1" || e.GetVersion() != 4 {
		t.Errorf("event = %v", got)
	}
	wantJSON(t, got.GetEvent(), `{"deposited": {"amount": "4"}}`, true)
	_, err = client.GetEvent(ctx, urdrv1.GetEventRequest_builder{EventKey: localToken(last.Token)}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = client.GetEvent(ctx, urdrv1.GetEventRequest_builder{EventKey: nextPosition(t, last.Token)}.Build())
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
	wantJSON(t, page.GetEvents()[0], `{"deposited": {"amount": "1"}}`, true)
}

func TestAdminServiceGivesNoJSONForFieldsTheUnionDoesNotHave(t *testing.T) {
	accountApps(t, testAdminServiceGivesNoJSONForFieldsTheUnionDoesNotHave)
}

func testAdminServiceGivesNoJSONForFieldsTheUnionDoesNotHave(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	// As if a newer process appended events of a new case 99 (= 1), and of
	// the deposited case with a new field 99 (= 1).
	for _, data := range []string{"980601", "1203980601"} {
		last := deposits(t, f, 1)
		k := tokenKey(t, last.Token)
		q := `UPDATE urdr_events SET data = '\x%s'::bytea WHERE shard = %d AND seq = %d`
		if _, err := f.db.Exec(ctx, fmt.Sprintf(q, data, k.Shard, k.Seq)); err != nil {
			t.Fatal(err)
		}
		got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{EventKey: last.Token}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if e := got.GetEvent(); e.GetJson() != "" || fmt.Sprintf("%x", e.GetEvent().GetEvent().GetValue()) != data {
			t.Errorf("%s: event = %v, want no json and the event's bytes", data, e)
		}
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
	_, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{EventKey: last.Token}.Build())
	wantCode(t, err, connect.CodeNotFound)
}

func streamIDs(res *urdrv1.ListStreamsResponse) []string {
	var out []string
	for _, st := range res.GetStreams() {
		out = append(out, st.GetStreamId())
	}
	return out
}

func TestAdminServiceListsTheStreamsOfAType(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	start := time.Now().Add(-time.Second)
	for _, id := range []string{"b1", "a10", "a1", "a2", "a1", "B2", "a%", "a_", "aé", "aéz", "a\U0010FFFF"} {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	// A stream of another type, and a deleted one, are not listed.
	other := store.Write{Stream: store.StreamRef{Type: "other", ID: "a3"}, Events: []store.NewEvent{{Case: "x", Data: []byte{}}}}
	if _, err := f.another().Append(ctx, store.Append{Writes: []store.Write{other}},
		func(context.Context, store.Tx, []store.Record) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "a2"); err != nil {
		t.Fatal(err)
	}

	list := func(req *urdrv1.ListStreamsRequest_builder) []string {
		t.Helper()
		req.StreamType = "account"
		res, err := client.ListStreams(ctx, req.Build())
		if err != nil {
			t.Fatal(err)
		}
		return streamIDs(res)
	}
	// In the ids' byte order, whatever the database's collation.
	all := []string{"B2", "a%", "a1", "a10", "a_", "aé", "aéz", "a\U0010FFFF", "b1"}
	if got := list(&urdrv1.ListStreamsRequest_builder{}); !reflect.DeepEqual(got, all) {
		t.Fatalf("streams %q, want %q", got, all)
	}
	res, err := client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "account", IdPrefix: "a1", Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	a1 := res.GetStreams()[0]
	if a1.GetStreamType() != "account" || a1.GetStreamId() != "a1" || a1.GetVersion() != 2 ||
		a1.GetUpdatedAt().AsTime().Before(start) || time.Since(a1.GetUpdatedAt().AsTime()) > time.Minute {
		t.Errorf("stream a1 = %v, want version 2 updated just now", a1)
	}

	for _, tt := range []struct {
		name string
		req  *urdrv1.ListStreamsRequest_builder
		want []string
	}{
		{"prefix", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a1"}, []string{"a1", "a10"}},
		{"multibyte prefix", &urdrv1.ListStreamsRequest_builder{IdPrefix: "aé"}, []string{"aé", "aéz"}},
		{"% in the prefix", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a%"}, []string{"a%"}},
		{"_ in the prefix", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a_"}, []string{"a_"}},
		{"the last rune", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a\U0010FFFF"}, []string{"a\U0010FFFF"}},
		{"no match", &urdrv1.ListStreamsRequest_builder{IdPrefix: "c"}, nil},
		{"limit", &urdrv1.ListStreamsRequest_builder{Limit: 1}, []string{"B2"}},
		{"after", &urdrv1.ListStreamsRequest_builder{AfterId: "a1", Limit: 1}, []string{"a10"}},
		{"after one not stored", &urdrv1.ListStreamsRequest_builder{AfterId: "a5"}, []string{"a_", "aé", "aéz", "a\U0010FFFF", "b1"}},
		{"after one before the prefix", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a1", AfterId: "B2"}, []string{"a1", "a10"}},
		{"after the prefix's last", &urdrv1.ListStreamsRequest_builder{IdPrefix: "a1", AfterId: "a10"}, nil},
	} {
		if got := list(tt.req); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: streams %q, want %q", tt.name, got, tt.want)
		}
	}

	// Page by page, as the console and urdr streams read them.
	var paged []string
	for after := ""; ; {
		page := list(&urdrv1.ListStreamsRequest_builder{IdPrefix: "a", AfterId: after, Limit: 2})
		paged = append(paged, page...)
		if len(page) < 2 {
			break
		}
		after = page[len(page)-1]
	}
	if want := all[1:8]; !reflect.DeepEqual(paged, want) {
		t.Errorf("pages %q, want %q", paged, want)
	}

	_, err = client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "other"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "other", StreamId: "a3"}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
