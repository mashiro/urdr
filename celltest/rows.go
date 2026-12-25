package celltest

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
)

// listed declares orders with a list that is indexed by email.
func listed(version string) *v.EmissionType {
	return orders(func(o *v.EmissionType) {
		o.SetClaims([]*v.ClaimRule{v.ClaimRule_builder{Namespace: "orders", Version: version, List: true}.Build()})
	})
}

// orderRow is the row of an order, which has none without an email.
func orderRow(stream int, email, data string) *v.RowChange {
	r := v.RowChange_builder{StreamIndex: uint32(stream), List: "orders", Indexes: []string{"", "email"}}
	if email != "" {
		r.Data = []byte(data)
		r.Keys = []*v.RowKey{v.RowKey_builder{}.Build(), v.RowKey_builder{Index: "email", Value: email}.Build()}
	}
	return r.Build()
}

func (e *emissionCell) put(t *v.EmissionType, id string, version uint64, row *v.RowChange) error {
	_, err := e.CommitAtomic(e.t.Context(), v.CommitAtomicRequest_builder{
		Decisions: []*v.CommitDecisionRequest{e.order(t, id, version, placed)}, Rows: []*v.RowChange{row},
	}.Build())
	return err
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
	if !slices.Equal(got, want) || out.GetMore() {
		e.t.Fatalf("the list by %q has %q, more %v, want %q", email, got, out.GetMore(), want)
	}
}

// checkRows stores rows with the events that they come from.
func checkRows(t *testing.T, e *emissionCell) {
	e.extend(declare(listed("1")))
	typ := listed("1")
	e.wantRows("1", "")
	e.must(e.put(typ, "b", 0, orderRow(0, "x@a", "b1")))
	e.must(e.put(typ, "a", 0, orderRow(0, "x@a", "a1")))
	e.wantRows("1", "", "a=a1", "b=b1")
	e.wantRows("1", "x@a", "a=a1", "b=b1")

	// A row leaves its former place.
	e.must(e.put(typ, "a", 1, orderRow(0, "y@a", "a2")))
	e.wantRows("1", "", "a=a2", "b=b1")
	e.wantRows("1", "x@a", "b=b1")
	e.wantRows("1", "y@a", "a=a2")
	e.must(e.put(typ, "a", 2, orderRow(0, "y@a", "a3")))
	e.wantRows("1", "y@a", "a=a3")

	// A decision that is refused changes nothing.
	e.want("a stale decision", e.put(typ, "a", 1, orderRow(0, "z@a", "late")), code(connect.CodeAborted))
	e.wantRows("1", "z@a")
	e.wantRows("1", "y@a", "a=a3")

	// Repeating a command neither fails nor changes the row.
	again := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(typ, "b", 1, placed)}, Rows: []*v.RowChange{orderRow(0, "x@a", "b2")}}.Build()
	for range 2 {
		if _, err := e.CommitAtomic(t.Context(), again); err != nil {
			t.Fatal(err)
		}
		e.wantRows("1", "x@a", "b=b2")
	}

	// Without a row the stream is in no index, and it can come back.
	e.must(e.put(typ, "a", 3, orderRow(0, "", "")))
	e.wantRows("1", "", "b=b2")
	e.wantRows("1", "y@a")
	e.must(e.put(typ, "a", 4, orderRow(0, "y@a", "a5")))
	e.wantRows("1", "y@a", "a=a5")

	// A command on two streams changes both rows.
	pair := e.order(typ, "a", 5, placed)
	second := e.order(typ, "b", 2, placed)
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
	other := orderRow(0, "x@a", "c")
	other.SetList("others")
	e.want("a list that the stream type does not declare", e.put(typ, "c", 0, other), emission.IsRefused)
	e.want("a claim in a list", func() error {
		_, err := e.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(typ, "c", 0, placed)},
			Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: "orders", Claim: []string{"x"}}.Build()}}.Build())
		return err
	}(), emission.IsRefused)
	twice := orderRow(0, "x@a", "c")
	twice.SetKeys(append(twice.GetKeys(), twice.GetKeys()[1]))
	e.want("two keys in one index", e.put(typ, "c", 0, twice), code(connect.CodeInvalidArgument))
	e.want("a row that is too large", e.put(typ, "c", 0, orderRow(0, "x@a", strings.Repeat("x", 64<<10+1))), code(connect.CodeResourceExhausted))
	e.must(e.put(typ, "c", 0, orderRow(0, strings.Repeat("e", 512), strings.Repeat("x", 64<<10))))
}

// checkRowPages goes through a list that changes between the pages.
func checkRowPages(t *testing.T, e *emissionCell) {
	e.extend(declare(listed("")))
	typ := listed("")
	big := strings.Repeat("x", 60<<10)
	// The order is that of the bytes, whatever the locale of the database.
	ids := []string{"B", "Z", "a", "a-1", "a1", "é"}
	for _, id := range ids {
		e.must(e.put(typ, id, 0, orderRow(0, "x@a", id)))
	}
	e.must(e.put(typ, "a", 1, orderRow(0, "", "")))
	e.must(e.put(typ, "b", 0, orderRow(0, "x@a/", "other")))
	walk := func(limit int, between func(page int)) (got []string) {
		after := ""
		for page := 1; ; page++ {
			out, err := e.page("", "x@a", after, limit)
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
			e.must(e.put(typ, "B", 1, orderRow(0, "", "")))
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
		e.must(e.put(typ, id, 0, orderRow(0, "big@a", big)))
	}
	got, pages, after := nil, 0, ""
	for more := true; more; pages++ {
		out, err := e.page("", "big@a", after, 1000)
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
	e.extend(declare(listed("")))
	typ := listed("")
	put := func(id string, version uint64, sort string) {
		t.Helper()
		row := orderRow(0, "x@a", id+sort)
		// The order can differ between the indexes.
		row.GetKeys()[1].SetSort(sort)
		e.must(e.put(typ, id, version, row))
	}
	walk := func(limit int, descending bool, between func(page int)) (got []string) {
		r := v.ListRowsRequest_builder{List: "orders", Index: "email", Value: "x@a", Descending: descending, Limit: int32(limit)}.Build()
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
	e.wantRows("", "", "a=a3", "b=b1", "c=c", "d=d1", "e=e10", "f=fé")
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

// checkRowRebuild changes what the rows of stored events are.
func checkRowRebuild(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	for _, id := range []string{"a", "b", "c"} {
		e.must(e.commit(e.order(orders(), id, 0, placed)))
	}
	change := func(id, version string, rows map[string]string) *v.EmissionOperation {
		t.Helper()
		op := e.mustBegin(id, declare(listed(version)))
		if !slices.Equal(op.GetNamespaces(), []string{"orders"}) || op.GetRebuilt() {
			t.Fatal(op)
		}
		r := v.RebuildClaimsRequest_builder{Stage: e.at(op), Done: true}.Build()
		for id, data := range rows {
			r.SetRows(append(r.GetRows(), v.StreamRow_builder{StreamType: "order", StreamId: id, Row: orderRow(0, "x@a", data)}.Build()))
		}
		if _, err := e.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "c"}.Build()); err != nil {
			t.Fatal(err)
		}
		if _, err := e.RebuildClaims(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		return op
	}
	op := change("first", "1", map[string]string{"a": "a1", "b": "b1", "c": "c1"})
	_, err := e.page("1", "", "", 0)
	e.want("a list that is not there yet", err, emission.IsRefused)
	e.must(e.activate(op))
	e.read()
	e.wantRows("1", "", "a=a1", "b=b1")

	// The former rows answer until the new ones take over.
	op = change("second", "2", map[string]string{"a": "a2"})
	e.wantRows("1", "", "a=a1", "b=b1")
	e.want("a row during the rebuild", e.put(listed("1"), "a", 1, orderRow(0, "x@a", "no")), emission.IsClosed)
	e.must(e.activate(op))
	e.read()
	e.wantRows("2", "", "a=a2")
	e.must(e.put(listed("2"), "b", 1, orderRow(0, "x@a", "b2")))
	e.wantRows("2", "x@a", "a=a2", "b=b2")
	_, err = e.page("1", "", "", 0)
	e.want("the former version", err, emission.IsRefused)

	// Aborting leaves the rows alone.
	op = change("third", "3", map[string]string{"a": "a3"})
	e.must(e.abort(op))
	e.read()
	e.wantRows("2", "", "a=a2", "b=b2")
	e.must(e.put(listed("2"), "a", 1, orderRow(0, "x@a", "a4")))
	e.wantRows("2", "", "a=a4", "b=b2")
}

// checkRowRace lets writers of other streams change one list at once. None of
// them fails because of the others.
func checkRowRace(t *testing.T, e *emissionCell) {
	e.extend(declare(listed("")))
	typ := listed("")
	const writers, changes = 8, 12
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for w := range writers {
		requests := make([]*v.CommitAtomicRequest, changes)
		for i := range requests {
			email := fmt.Sprintf("%d@a", i%2)
			requests[i] = v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(typ, fmt.Sprint("s", w), uint64(i), placed)},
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
	e.wantRows("", "0@a")
	e.wantRows("", "1@a", want...)
}
