package urdr_test

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/permit"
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
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	last := deposits(t, f, 1, 2, 3, 4)

	got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: endOf(t, last.Token)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if e := got.GetEvent().GetEvent(); e.GetPosition() != endOf(t, last.Token) || e.GetStreamId() != "1" || e.GetVersion() != 4 {
		t.Errorf("event = %v", got)
	}
	wantJSON(t, got.GetEvent(), `{"deposited": {"amount": "4"}}`, true)
	_, err = client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: "unscoped"}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: nextPosition(t, endOf(t, last.Token))}.Build())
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
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)
	// As if a newer process appended an empty event of a new case 99, and one of
	// the deposited case with a new field 99 (= 1).
	contract, err := f.cell.ReadEmission(ctx, &urdrv1.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	account := contract.GetContract().GetTypes()[0]
	account.SetCases(append(account.GetCases(), urdrv1.EmissionCase_builder{Number: 99, Name: "newer"}.Build()))
	if _, err := f.cell.ExtendEmission(ctx, urdrv1.ExtendEmissionRequest_builder{SourceEpoch: contract.GetSourceEpoch(), Declared: contract.GetContract(),
		Stored: []*urdrv1.StoredCases{urdrv1.StoredCases_builder{StreamType: "account", Numbers: []int32{99}}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	for i, tt := range []struct{ name, data string }{{"newer", "9a0600"}, {"deposited", "1203980601"}} {
		data := tt.data
		raw, err := hex.DecodeString(data)
		if err != nil {
			t.Fatal(err)
		}
		decision := urdrv1.CommitDecisionRequest_builder{StreamType: "account", StreamId: "1", ExpectedVersion: uint64(i), CommandId: data, Command: "deposit", Events: []*urdrv1.DecidedEvent{urdrv1.DecidedEvent_builder{EventCase: tt.name, Data: raw}.Build()}}.Build()
		permit.Follow(t, f.cell, decision)
		last, err := f.cell.CommitDecision(ctx, decision)
		if err != nil {
			t.Fatal(err)
		}
		got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: endOf(t, last.GetToken())}.Build())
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
	_, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: endOf(t, last.Token)}.Build())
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
	if _, err := f.cell.CommitDecision(ctx, urdrv1.CommitDecisionRequest_builder{StreamType: "other", StreamId: "a3", Command: "add", CommandId: "other", Events: []*urdrv1.DecidedEvent{urdrv1.DecidedEvent_builder{EventCase: "x", Data: []byte{}}.Build()}}.Build()); err != nil {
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
	// The order belongs to the Cell. Check membership and stable pagination.
	all := []string{"B2", "a%", "a1", "a10", "a_", "aé", "aéz", "a\U0010FFFF", "b1"}
	order := list(&urdrv1.ListStreamsRequest_builder{})
	got := slices.Clone(order)
	slices.Sort(got)
	if !reflect.DeepEqual(got, all) {
		t.Fatalf("streams %q, want %q", got, all)
	}
	res, err := client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "account", IdPrefix: "a1", Limit: 2}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if len(res.GetStreams()) != 2 {
		t.Fatal(res)
	}
	a1 := res.GetStreams()[0]
	if a1.GetStreamId() != "a1" {
		a1 = res.GetStreams()[1]
	}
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
		{"limit", &urdrv1.ListStreamsRequest_builder{Limit: 1}, order[:1]},
		{"after", &urdrv1.ListStreamsRequest_builder{AfterId: order[0], Limit: 1}, order[1:2]},
	} {
		got := list(tt.req)
		slices.Sort(got)
		if !slices.Equal(got, tt.want) {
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
	if want := slices.DeleteFunc(order, func(id string) bool { return !strings.HasPrefix(id, "a") }); !reflect.DeepEqual(paged, want) {
		t.Errorf("pages %q, want %q", paged, want)
	}

	_, err = client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "other"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "other", StreamId: "a3"}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
