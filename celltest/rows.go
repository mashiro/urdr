package celltest

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
)

// listed declares orders with a list, in the given versions.
func listed(versions ...string) *v.EmissionContract {
	c := declare(orders())
	for _, version := range versions {
		c.SetLists(append(c.GetLists(), v.ListVersion_builder{StreamType: "order", List: "orders", Version: version}.Build()))
	}
	return c
}

// orderRow is the row of an order, which has none without an email.
func orderRow(stream int, email, data string) *v.RowChange {
	r := v.RowChange_builder{StreamIndex: uint32(stream), List: "orders", Version: "1", Indexes: []string{"", "email"}}
	if email != "" {
		r.Data = []byte(data)
		r.Keys = []*v.RowKey{v.RowKey_builder{}.Build(), v.RowKey_builder{Index: "email", Value: email}.Build()}
	}
	return r.Build()
}

// follows gives decisions the permit of a release that has these lists.
func (e *emissionCell) follows(lists *v.EmissionContract, ds ...*v.CommitDecisionRequest) {
	for _, d := range ds {
		d.SetEmission(emission.Permits(e.epoch, e.state, lists)[d.GetStreamType()])
	}
}

// placeAs stores an event as a release that has these lists.
func (e *emissionCell) placeAs(lists *v.EmissionContract, id string, version uint64, rows ...*v.RowChange) error {
	d := e.order(orders(), id, version, placed)
	e.follows(lists, d)
	if len(rows) == 0 {
		return e.commit(d)
	}
	_, err := e.CommitAtomic(e.t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}, Rows: rows}.Build())
	return err
}

func (e *emissionCell) put(id string, version uint64, row *v.RowChange) error {
	return e.placeAs(listed("1"), id, version, row)
}

func (e *emissionCell) remove(id string) {
	e.t.Helper()
	if _, err := e.DeleteStream(e.t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id}.Build()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *emissionCell) page(version, email, after string, limit int) (*v.ListRowsResponse, error) {
	r := v.ListRowsRequest_builder{List: "orders", Version: version, Limit: int32(limit)}
	if email != "" {
		r.Index, r.Value = "email", email
	}
	if after != "" {
		r.After = v.RowPlace_builder{StreamId: after}.Build()
	}
	return e.ListRows(e.t.Context(), r.Build())
}

// wantRows compares a list with "id=data" for each row.
func (e *emissionCell) wantRows(version, email string, want ...string) {
	e.t.Helper()
	out, err := e.page(version, email, "", 0)
	if err != nil {
		e.t.Fatal(err)
	}
	var got []string
	for _, r := range out.GetRows() {
		got = append(got, r.GetStreamId()+"="+string(r.GetData()))
	}
	if !slices.Equal(got, want) || out.GetMore() || len(out.GetOutdated()) > 0 {
		e.t.Fatalf("the list by %q has %q, more %v, want %q", email, got, out.GetMore(), want)
	}
}

// checkRows stores rows with the events that they come from.
func checkRows(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	e.wantRows("1", "")
	e.must(e.put("b", 0, orderRow(0, "x@a", "b1")))
	e.must(e.put("a", 0, orderRow(0, "x@a", "a1")))
	e.wantRows("1", "", "a=a1", "b=b1")
	e.wantRows("1", "x@a", "a=a1", "b=b1")

	// A row leaves its former place.
	e.must(e.put("a", 1, orderRow(0, "y@a", "a2")))
	e.wantRows("1", "", "a=a2", "b=b1")
	e.wantRows("1", "x@a", "b=b1")
	e.wantRows("1", "y@a", "a=a2")
	e.must(e.put("a", 2, orderRow(0, "y@a", "a3")))
	e.wantRows("1", "y@a", "a=a3")

	// A decision that is refused changes nothing.
	e.want("a stale decision", e.put("a", 1, orderRow(0, "z@a", "late")), code(connect.CodeAborted))
	e.wantRows("1", "z@a")
	e.wantRows("1", "y@a", "a=a3")

	// Repeating a command neither fails nor changes the row.
	retried := e.order(orders(), "b", 1, placed)
	e.follows(listed("1"), retried)
	again := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{retried}, Rows: []*v.RowChange{orderRow(0, "x@a", "b2")}}.Build()
	for range 2 {
		if _, err := e.CommitAtomic(t.Context(), again); err != nil {
			t.Fatal(err)
		}
		e.wantRows("1", "x@a", "b=b2")
	}

	// Without a row the stream is in no index, and it can come back.
	e.must(e.put("a", 3, orderRow(0, "", "")))
	e.wantRows("1", "", "b=b2")
	e.wantRows("1", "y@a")
	e.must(e.put("a", 4, orderRow(0, "y@a", "a5")))
	e.wantRows("1", "y@a", "a=a5")

	// A command on two streams changes both rows.
	pair := e.order(orders(), "a", 5, placed)
	second := e.order(orders(), "b", 2, placed)
	e.follows(listed("1"), pair, second)
	second.SetCommandId(pair.GetCommandId())
	second.SetPayload(pair.GetPayload())
	if _, err := e.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{pair, second},
		Rows: []*v.RowChange{orderRow(0, "p@a", "a6"), orderRow(1, "p@a", "b3")}}.Build()); err != nil {
		t.Fatal(err)
	}
	e.wantRows("1", "p@a", "a=a6", "b=b3")

	if _, err := e.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "a"}.Build()); err != nil {
		t.Fatal(err)
	}
	e.wantRows("1", "", "b=b3")
	e.wantRows("1", "p@a", "b=b3")

	_, err := e.page("2", "", "", 0)
	e.want("another version of the list", err, emission.IsRefused)
	twice := orderRow(0, "x@a", "c")
	twice.SetKeys(append(twice.GetKeys(), twice.GetKeys()[1]))
	e.want("two keys in one index", e.put("c", 0, twice), code(connect.CodeInvalidArgument))
	e.want("a row that is too large", e.put("c", 0, orderRow(0, "x@a", strings.Repeat("x", 64<<10+1))), code(connect.CodeResourceExhausted))
	e.must(e.put("c", 0, orderRow(0, strings.Repeat("e", 512), strings.Repeat("x", 64<<10))))
}

// checkRowPages goes through a list that changes between the pages.
func checkRowPages(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	big := strings.Repeat("x", 60<<10)
	// The order is that of the bytes, whatever the locale of the database.
	ids := []string{"B", "Z", "a", "a-1", "a1", "é"}
	for _, id := range ids {
		e.must(e.put(id, 0, orderRow(0, "x@a", id)))
	}
	e.must(e.put("a", 1, orderRow(0, "", "")))
	e.must(e.put("b", 0, orderRow(0, "x@a/", "other")))
	walk := func(limit int, between func(page int)) (got []string) {
		after := ""
		for page := 1; ; page++ {
			out, err := e.page("1", "x@a", after, limit)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range out.GetRows() {
				got = append(got, r.GetStreamId())
				after = r.GetStreamId()
			}
			if !out.GetMore() {
				return got
			}
			if len(out.GetRows()) == 0 {
				t.Fatal("an empty page before the last one")
			}
			between(page)
		}
	}
	for limit := 1; limit <= 6; limit++ {
		if got := walk(limit, func(int) {}); !slices.Equal(got, []string{"B", "Z", "a-1", "a1", "é"}) {
			t.Fatalf("pages of %d: %q", limit, got)
		}
	}
	// A row that goes behind the reader moves no other row out of its way.
	got := walk(2, func(page int) {
		if page == 1 {
			e.must(e.put("B", 1, orderRow(0, "", "")))
		}
	})
	if !slices.Equal(got, []string{"B", "Z", "a-1", "a1", "é"}) {
		t.Fatalf("a row went away between the pages: %q", got)
	}

	// Large rows end a page before its limit.
	var want []string
	for i := range 20 {
		id := fmt.Sprintf("n%02d", i)
		want = append(want, id)
		e.must(e.put(id, 0, orderRow(0, "big@a", big)))
	}
	got, pages, after := nil, 0, ""
	for more := true; more; pages++ {
		out, err := e.page("1", "big@a", after, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range out.GetRows() {
			if !bytes.Equal(r.GetData(), []byte(big)) {
				t.Fatal("damaged row")
			}
			got = append(got, r.GetStreamId())
		}
		after, more = got[len(got)-1], out.GetMore()
	}
	if !slices.Equal(got, want) || pages < 2 {
		t.Fatalf("%d pages: %q", pages, got)
	}
}

// checkRowOrder goes through a list in the order of its sort values.
func checkRowOrder(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	put := func(id string, version uint64, sort string) {
		t.Helper()
		row := orderRow(0, "x@a", id+sort)
		// The order can differ between the indexes.
		row.GetKeys()[1].SetSort(sort)
		e.must(e.put(id, version, row))
	}
	walk := func(limit int, descending bool, between func(page int)) (got []string) {
		r := v.ListRowsRequest_builder{List: "orders", Version: "1", Index: "email", Value: "x@a", Descending: descending, Limit: int32(limit)}.Build()
		for page := 1; ; page++ {
			out, err := e.ListRows(t.Context(), r)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range out.GetRows() {
				got = append(got, string(row.GetData()))
				r.SetAfter(v.RowPlace_builder{Sort: row.GetSort(), StreamId: row.GetStreamId()}.Build())
			}
			if !out.GetMore() {
				return got
			}
			between(page)
		}
	}
	nothing := func(int) {}
	put("a", 0, "3")
	put("b", 0, "1")
	put("c", 0, "")
	put("d", 0, "1")
	put("e", 0, "10")
	put("f", 0, "é")
	e.wantRows("1", "", "a=a3", "b=b1", "c=c", "d=d1", "e=e10", "f=fé")
	want := []string{"c", "b1", "d1", "e10", "a3", "fé"}
	reversed := slices.Clone(want)
	slices.Reverse(reversed)
	for limit := 1; limit <= 7; limit++ {
		if got := walk(limit, false, nothing); !slices.Equal(got, want) {
			t.Fatalf("pages of %d: %q", limit, got)
		}
		if got := walk(limit, true, nothing); !slices.Equal(got, reversed) {
			t.Fatalf("pages of %d backwards: %q", limit, got)
		}
	}
	// A row that moves can come again. All others come once.
	got := walk(2, false, func(page int) {
		if page == 1 {
			put("c", 1, "2")
		}
	})
	if !slices.Equal(got, []string{"c", "b1", "d1", "e10", "c2", "a3", "fé"}) {
		t.Fatalf("a row moved between the pages: %q", got)
	}
	// Only the place in the index changes, and nothing stays at the former one.
	put("b", 1, "9")
	if got := walk(3, true, nothing); !slices.Equal(got, []string{"fé", "b9", "a3", "c2", "e10", "d1"}) {
		t.Fatalf("a row moved: %q", got)
	}
	if _, err := e.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "b"}.Build()); err != nil {
		t.Fatal(err)
	}
	if got := walk(3, true, nothing); !slices.Equal(got, []string{"fé", "a3", "c2", "e10", "d1"}) {
		t.Fatalf("a stream was deleted: %q", got)
	}
}

// storeRows stores rows as "id=version" for each stream, whose data is
// "id/version".
func (e *emissionCell) storeRows(version string, fill *v.RowFill, rows ...string) (*v.StoreRowsResponse, error) {
	r := v.StoreRowsRequest_builder{SourceEpoch: e.epoch, StreamType: "order", List: "orders", Version: version, Fill: fill}.Build()
	for _, row := range rows {
		id, at, _ := strings.Cut(row, "=")
		n, err := strconv.ParseUint(at, 10, 64)
		if err != nil {
			e.t.Fatal(err)
		}
		change := orderRow(0, "x@a", id+"/"+at)
		change.SetVersion(version)
		r.SetRows(append(r.GetRows(), v.StreamRow_builder{StreamId: id, Version: n, Row: change}.Build()))
	}
	return e.StoreRows(e.t.Context(), r)
}

// wantList compares the rows of a version and its outdated streams, each as
// "id=version".
func (e *emissionCell) wantList(version string, rows []string, outdated ...string) {
	e.t.Helper()
	out, err := e.page(version, "x@a", "", 0)
	if err != nil {
		e.t.Fatal(err)
	}
	var got, old []string
	for _, r := range out.GetRows() {
		got = append(got, string(r.GetData()))
	}
	for _, r := range out.GetOutdated() {
		old = append(old, fmt.Sprint(r.GetStreamId(), "=", r.GetVersion()))
	}
	if !slices.Equal(got, rows) || !slices.Equal(old, outdated) || out.GetMore() || out.GetMoreOutdated() {
		e.t.Fatalf("version %q has %q and outdated %q, want %q and %q", version, got, old, rows, outdated)
	}
}

func fillRows(from, to string, done bool) *v.RowFill {
	return v.RowFill_builder{Cursor: from, NextCursor: to, Done: done}.Build()
}

// checkRowVersions changes what the rows are while two releases store events.
// No command waits or fails.
func checkRowVersions(t *testing.T, e *emissionCell) {
	stored := func(out *v.StoreRowsResponse, err error) func(cursor string, ready bool) {
		t.Helper()
		return func(cursor string, ready bool) {
			t.Helper()
			if err != nil || out.GetCursor() != cursor || out.GetReady() != ready {
				t.Fatalf("%v, %v, want the cursor %q, ready %v", out, err, cursor, ready)
			}
		}
	}
	old := listed()
	e.extend(old)
	for _, id := range []string{"a", "b", "c", "d"} {
		e.must(e.placeAs(old, id, 0))
	}
	_, err := e.page("1", "", "", 0)
	e.want("a list that nobody has declared", err, emission.IsRefused)

	one := listed("1")
	e.extend(one)
	_, err = e.page("1", "", "", 0)
	e.want("a list without the stored events", err, code(connect.CodeUnavailable))
	if emission.IsRefused(err) {
		t.Fatal("the contract does not have the list")
	}
	stored(e.storeRows("1", nil))("", false)

	// The first page. "b" gets an event after its row was made, from a release
	// without the list, and "a" from one with it.
	e.must(e.placeAs(old, "b", 1))
	e.must(e.placeAs(one, "a", 1, orderRow(0, "x@a", "a/2")))
	stored(e.storeRows("1", fillRows("", "b", false), "a=1", "b=1"))("b", false)
	stored(e.storeRows("1", fillRows("", "b", false), "a=2", "b=2"))("b", false) // It is late.
	e.remove("c")
	stored(e.storeRows("1", fillRows("b", "", true), "c=1", "d=1"))("", true)
	e.read()
	// Both rows that came late are outdated, also the one that a command has made.
	e.wantList("1", []string{"a/2", "b/1", "d/1"}, "a=2", "b=2")
	stored(e.storeRows("1", nil, "a=2", "b=1"))("", true)
	e.wantList("1", []string{"a/2", "b/1", "d/1"}, "b=2")
	stored(e.storeRows("1", nil, "b=2"))("", true)
	e.wantList("1", []string{"a/2", "b/2", "d/1"})

	// Two releases, each with its own version. "d" keeps its row in the former one.
	two := listed("2")
	e.extend(two)
	for from, more := "", true; more; {
		next := map[string]string{"": "a", "a": "b"}[from]
		row := map[string]string{"": "a=2", "a": "b=2", "b": "d=1"}[from]
		if _, err := e.storeRows("2", fillRows(from, next, next == ""), row); err != nil {
			t.Fatal(err)
		}
		from, more = next, next != ""
	}
	e.read()
	e.wantList("2", []string{"a/2", "b/2", "d/1"})
	second := orderRow(0, "x@a", "a/3")
	second.SetVersion("2")
	e.must(e.placeAs(two, "a", 2, second))
	e.must(e.placeAs(one, "b", 2, orderRow(0, "x@a", "b/3")))
	e.wantList("1", []string{"a/2", "b/3", "d/1"}, "a=3")
	e.wantList("2", []string{"a/3", "b/2", "d/1"}, "b=3")
	// A release that knows both stores both. One that leaves out a row says that it
	// stays as it is.
	first := orderRow(0, "x@a", "d/2")
	second = proto.CloneOf(second)
	second.SetData([]byte("d/2"))
	both := listed("1", "2")
	e.must(e.placeAs(both, "d", 1, first, second))
	e.must(e.placeAs(both, "d", 2))
	e.wantList("1", []string{"a/2", "b/3", "d/2"}, "a=3")
	e.wantList("2", []string{"a/3", "b/2", "d/2"}, "b=3")
	// A pair marks both of its streams, and a decision without events none.
	x, y := e.order(orders(), "a", 3, placed), e.order(orders(), "d", 3, placed)
	y.SetCommandId(x.GetCommandId())
	y.SetPayload(x.GetPayload())
	e.follows(one, x, y)
	if _, err := e.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{x, y}}.Build()); err != nil {
		t.Fatal(err)
	}
	nothing := e.order(orders(), "e", 0)
	e.follows(one, nothing)
	e.must(e.commit(nothing))
	e.wantList("2", []string{"a/3", "b/2", "d/2"}, "a=4", "b=3", "d=4")
	e.remove("a")
	stored(e.storeRows("2", nil, "a=0", "b=3", "d=4"))("", true)
	e.wantList("2", []string{"b/3", "d/4"})

	// The former version goes, and comes back when a process still has it.
	retire := func(lists *v.EmissionContract) {
		t.Helper()
		if _, err := e.RetireLists(t.Context(), v.RetireListsRequest_builder{SourceEpoch: e.epoch, Declared: lists}.Build()); err != nil {
			t.Fatal(err)
		}
		e.read()
	}
	retire(two)
	_, err = e.page("1", "", "", 0)
	e.want("a list that is retired", err, emission.IsRefused)
	_, err = e.storeRows("1", nil, "b=3")
	e.want("rows of a list that is retired", err, emission.IsRefused)
	e.must(e.placeAs(one, "b", 3, orderRow(0, "x@a", "b/4")))
	e.wantList("2", []string{"b/3", "d/4"}, "b=4")
	e.extend(one)
	stored(e.storeRows("1", fillRows("", "", true), "d=4"))("", true)
	e.read()
	e.wantList("1", []string{"d/4"})
	e.wantList("2", []string{"b/3", "d/4"}, "b=4")

	// One version too many replaces the oldest.
	for _, version := range []string{"3", "4", "5"} {
		e.extend(listed(version))
	}
	_, err = e.page("2", "", "", 0)
	e.want("the oldest version", err, emission.IsRefused)
	e.wantList("1", []string{"d/4"})
	retire(listed())
	if n := len(e.contract.GetLists()); n != 0 {
		t.Fatalf("%d lists are left", n)
	}
	e.must(e.placeAs(old, "b", 4))
}

// checkRowOperation lets a list come while an operation runs.
func checkRowOperation(t *testing.T, e *emissionCell) {
	e.extend(listed())
	e.must(e.placeAs(listed(), "a", 0))
	owner := e.shipping("shipping", "paid")
	op := e.mustBegin("require", declare(orders(), owner))
	e.extend(listed("1"))
	e.must(e.placeAs(listed(), "a", 1))
	if _, err := e.storeRows("1", fillRows("", "", true), "a=2"); err != nil {
		t.Fatal(err)
	}
	e.read()
	e.wantList("1", []string{"a/2"})
	again, err := e.begin("require", declare(orders(), owner))
	if err != nil || again.GetNumber() != op.GetNumber() {
		t.Fatalf("the operation after a list changed = %v, %v", again, err)
	}
	e.drain(owner)
	e.must(e.activate(op))
	e.read()
	e.wantList("1", []string{"a/2"})
	e.must(e.placeAs(listed(), "a", 2))
	e.wantList("1", []string{"a/2"}, "a=3")
}

// checkRowsBesideWaiting declares a stream type that waits for its owner beside
// one with a list.
func checkRowsBesideWaiting(t *testing.T, e *emissionCell) {
	declared := listed("1")
	waits := proto.CloneOf(orders())
	waits.SetStreamType("parcel")
	declared.SetTypes(append(declared.GetTypes(), waits))
	declared.SetRequired([]*v.RequiredProcessing{v.RequiredProcessing_builder{Subscriber: "nobody", ContractId: "none", ProcessingId: "nobody", StreamType: "parcel", Cases: []string{"paid"}}.Build()})
	declared.SetLists(append(declared.GetLists(), v.ListVersion_builder{StreamType: "parcel", List: "parcels", Version: "1"}.Build()))
	e.extend(declared)
	if len(e.contract.GetTypes()) != 1 || len(e.contract.GetLists()) != 1 {
		t.Fatalf("the contract is %v", e.contract)
	}
	e.wantRows("1", "")
}

// checkRowsBehind stores rows of streams that go on changing.
func checkRowsBehind(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	store := func(rows ...string) {
		t.Helper()
		if _, err := e.storeRows("1", nil, rows...); err != nil {
			t.Fatal(err)
		}
	}
	for version := range uint64(3) {
		e.must(e.placeAs(listed(), "a", version))
	}
	// The row is as new as what the caller has read, and is still outdated.
	store("a=1")
	e.wantList("1", []string{"a/1"}, "a=3")
	store("a=2")
	store("a=1")
	e.wantList("1", []string{"a/2"}, "a=3")
	// Neither does a late one replace the row of a command.
	e.must(e.placeAs(listed("1"), "a", 3, orderRow(0, "x@a", "a/4")))
	store("a=3")
	e.wantList("1", []string{"a/4"}, "a=4")
	store("a=4")
	e.wantList("1", []string{"a/4"})
	// Without a look at the stream the row is stored and stays outdated.
	e.must(e.placeAs(listed(), "a", 4))
	leave := v.StoreRowsRequest_builder{SourceEpoch: e.epoch, StreamType: "order", List: "orders", Version: "1", LeaveOutdated: true,
		Rows: []*v.StreamRow{v.StreamRow_builder{StreamId: "a", Version: 5, Row: orderRow(0, "x@a", "a/5")}.Build()}}.Build()
	if _, err := e.StoreRows(t.Context(), leave); err != nil {
		t.Fatal(err)
	}
	e.wantList("1", []string{"a/5"}, "a=5")
	store("a=5")
	e.wantList("1", []string{"a/5"})
	// A stream that has left the list does not come back with an older row.
	e.must(e.placeAs(listed(), "a", 5))
	e.must(e.placeAs(listed("1"), "a", 6, orderRow(0, "", "")))
	store("a=6")
	e.wantList("1", nil, "a=7")
	e.must(e.placeAs(listed("1"), "a", 7, orderRow(0, "x@a", "a/8")))
	e.wantList("1", []string{"a/8"}, "a=8")
	e.remove("a")
	if _, err := e.StoreRows(t.Context(), leave); err != nil {
		t.Fatal(err)
	}
	store("a=0")
	e.wantList("1", nil)
}

// checkRowsOfOtherCode compares the rows that a release makes with the stored ones.
func checkRowsOfOtherCode(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	e.must(e.placeAs(listed("1"), "a", 0, orderRow(0, "x@a", "a/1")))
	e.must(e.placeAs(listed("1"), "b", 0, orderRow(0, "y@a", "b/1")))
	e.must(e.placeAs(listed("1"), "c", 0, orderRow(0, "", "")))
	e.must(e.placeAs(listed("1"), "d", 0, orderRow(0, "x@a", "former")))
	e.must(e.placeAs(listed("1"), "e", 0, orderRow(0, "x@a", "e/1")))
	e.must(e.placeAs(listed(), "e", 1))
	e.must(e.placeAs(listed("1"), "f", 0, orderRow(0, "x@a", "f/1")))
	check := func(page *v.RowFill, ids ...string) *v.CheckRowsResponse {
		t.Helper()
		r := v.CheckRowsRequest_builder{SourceEpoch: e.epoch, StreamType: "order", List: "orders", Version: "1", Page: page}.Build()
		for _, id := range ids {
			row := orderRow(0, "x@a", id+"/1")
			if id == "f" {
				row = orderRow(0, "", "")
			}
			r.SetRows(append(r.GetRows(), v.StreamRow_builder{StreamId: id, Version: 1, Row: row}.Build()))
		}
		out, err := e.CheckRows(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if out := check(nil); out.GetCheck().GetCursor() != "" || out.GetCheck().HasCheckedAt() {
		t.Fatal(out)
	}
	// "b" has another value in an index, "c" none, "d" other data and "f" a row
	// too many. "e" is outdated anyway.
	if out := check(fillRows("", "f", false), "a", "b", "c", "d", "e", "f"); !slices.Equal(out.GetDifferent(), []string{"b", "c", "d", "f"}) || out.GetCheck().GetCursor() != "f" || !out.GetCheck().HasCheckedAt() {
		t.Fatal(out)
	}
	if out := check(fillRows("", "x", false), "a"); len(out.GetDifferent()) != 0 || out.GetCheck().GetCursor() != "f" {
		t.Fatal(out) // It is late.
	}
	if out := check(fillRows("f", "", true)); out.GetCheck().GetCursor() != "" {
		t.Fatal(out)
	}
	e.wantList("1", []string{"a/1", "former", "e/1", "f/1"}, "e=2")
}

// checkUnusedRows lets a version go that no release has used for some time.
func checkUnusedRows(t *testing.T, e *emissionCell) {
	use := func(lists *v.EmissionContract, unused time.Duration) {
		t.Helper()
		if _, err := e.RetireLists(t.Context(), v.RetireListsRequest_builder{SourceEpoch: e.epoch, Declared: lists, UnusedFor: durationpb.New(unused)}.Build()); err != nil {
			t.Fatal(err)
		}
		e.read()
	}
	has := func(want ...string) {
		t.Helper()
		var got []string
		for _, l := range e.contract.GetLists() {
			got = append(got, l.GetVersion())
		}
		if !slices.Equal(got, want) {
			t.Fatalf("the versions are %q, want %q", got, want)
		}
	}
	e.extend(listed("1"))
	e.extend(listed("2"))
	version := e.state.GetVersion()
	use(listed("2"), time.Nanosecond)
	has("1", "2") // Its time has only begun.
	use(listed("1"), time.Hour)
	use(listed("2"), time.Hour)
	has("1", "2")
	if e.state.GetVersion() != version {
		t.Fatal("recording a use has changed the contract")
	}
	// A release without the list lets it go, and one that does not know the stream
	// type says nothing about it.
	other := declare(proto.CloneOf(orders()))
	other.GetTypes()[0].SetStreamType("parcel")
	use(other, 0)
	has("1", "2")
	use(listed("2"), time.Nanosecond)
	has("2")
	use(listed("2"), time.Nanosecond)
	has("2")
	use(listed(), time.Nanosecond)
	has()
}

// checkManyOutdated has more outdated rows than a page tells.
func checkManyOutdated(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	const n = cellatomic.MaxOutdated + 3
	var wg sync.WaitGroup
	for w := range 8 {
		var ds []*v.CommitDecisionRequest
		for i := w; i < n; i += 8 {
			d := e.order(orders(), fmt.Sprintf("%03d", i), 0, placed)
			e.follows(listed(), d)
			ds = append(ds, d)
		}
		wg.Go(func() {
			for _, d := range ds {
				if _, err := e.CommitDecision(t.Context(), d); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	out, err := e.page("1", "", "", 0)
	if err != nil || !out.GetMoreOutdated() || len(out.GetOutdated()) != cellatomic.MaxOutdated || len(out.GetRows()) != 0 {
		t.Fatal(len(out.GetOutdated()), out.GetMoreOutdated(), err)
	}
	var rows []string
	for _, r := range out.GetOutdated()[:cellatomic.MaxClaims/2] {
		rows = append(rows, r.GetStreamId()+"=1")
	}
	if _, err := e.storeRows("1", nil, rows...); err != nil {
		t.Fatal(err)
	}
	out, err = e.page("1", "", "", 0)
	if err != nil || out.GetMoreOutdated() || len(out.GetOutdated()) != n-len(rows) || len(out.GetRows()) != 100 {
		t.Fatal(len(out.GetOutdated()), len(out.GetRows()), err)
	}
	// The outdated ones do not have the order of the page.
	backwards, err := e.ListRows(t.Context(), v.ListRowsRequest_builder{List: "orders", Version: "1", Descending: true}.Build())
	if err != nil || len(backwards.GetOutdated()) != n-len(rows) || backwards.GetOutdated()[0].GetStreamId() != fmt.Sprintf("%03d", len(rows)) {
		t.Fatal(backwards.GetOutdated(), err)
	}
	// A reader goes on after the ones that it has, up to the last one of now.
	after := v.ListRowsRequest_builder{List: "orders", Version: "1", OutdatedAfter: fmt.Sprintf("%03d", n-3)}.Build()
	out, err = e.ListRows(t.Context(), after)
	if err != nil || len(out.GetOutdated()) != 2 || len(out.GetRows()) != 0 || out.GetLastOutdated() != fmt.Sprintf("%03d", n-1) {
		t.Fatal(out, err)
	}
	for i := range len(rows) {
		e.must(e.placeAs(listed(), fmt.Sprintf("%03d", i), 1))
	}
	settled := v.ListRowsRequest_builder{List: "orders", Version: "1", Settled: true, Limit: 3}.Build()
	out, err = e.ListRows(t.Context(), settled)
	if err != nil || !out.GetMoreOutdated() || len(out.GetOutdated()) != cellatomic.MaxOutdated || len(out.GetRows()) != 3 || !out.GetMore() {
		t.Fatal(out, err)
	}
	_, err = e.storeRows("1", nil, append(rows, "x=1")...)
	e.want("too many rows", err, code(connect.CodeResourceExhausted))
	_, err = e.storeRows("1", nil, "b=1", "a=1")
	e.want("rows without an order", err, code(connect.CodeInvalidArgument))
	_, err = e.storeRows("1", fillRows("a", "a", false))
	e.want("a fill that goes nowhere", err, code(connect.CodeInvalidArgument))
}

// checkRowRace lets writers of other streams change one list at once. None of
// them fails because of the others.
func checkRowRace(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	const writers, changes = 8, 12
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for w := range writers {
		requests := make([]*v.CommitAtomicRequest, changes)
		for i := range requests {
			email := fmt.Sprintf("%d@a", i%2)
			d := e.order(orders(), fmt.Sprint("s", w), uint64(i), placed)
			e.follows(listed("1"), d)
			requests[i] = v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d},
				Rows: []*v.RowChange{orderRow(0, email, fmt.Sprint(i))}}.Build()
		}
		wg.Go(func() {
			for _, r := range requests {
				if _, err := e.CommitAtomic(t.Context(), r); err != nil {
					errs[w] = err
					return
				}
			}
		})
	}
	wg.Wait()
	var want []string
	for w, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, fmt.Sprintf("s%d=%d", w, changes-1))
	}
	e.wantRows("1", "0@a")
	e.wantRows("1", "1@a", want...)
}
