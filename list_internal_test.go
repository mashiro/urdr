package urdr

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func ordered[V SortValue](t *testing.T, values ...V) {
	t.Helper()
	keys := make([]string, len(values))
	for i, value := range values {
		keys[i] = sortable(value)
	}
	if !slices.IsSorted(keys) || len(slices.Compact(slices.Clone(keys))) != len(keys) {
		t.Errorf("%v sort as %q", values, keys)
	}
}

func TestSortValuesKeepTheirOrder(t *testing.T) {
	ordered[int64](t, math.MinInt64, -256, -1, 0, 1, 255, 256, math.MaxInt64)
	ordered[int32](t, math.MinInt32, -1, 0, 1, math.MaxInt32)
	ordered[uint64](t, 0, 1, 1<<40, math.MaxUint64)
	ordered(t, false, true)
	ordered(t, "", "B", "a", "a1", "b", "é")
	now := time.Now()
	ordered(t, nil, timestamppb.New(time.Unix(-5, 0)), timestamppb.New(time.Unix(-5, 1)), timestamppb.New(now), timestamppb.New(now.Add(1)), timestamppb.New(now.Add(time.Second)))
	if got := truncate(strings.Repeat("a", 511) + "é"); got != strings.Repeat("a", 511) {
		t.Errorf("a cut character: %q", got[500:])
	}
}

// Pages have the rows that a reader makes in the place of outdated ones. They
// are the same as the pages of a Cell without any.
func TestAPageWithRowsOfTheReader(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for round := range 2000 {
		type entry struct{ sort, data string }
		entries := func() *entry {
			if random.IntN(4) == 0 {
				return nil
			}
			return &entry{fmt.Sprint(random.IntN(4)), fmt.Sprint(random.IntN(1000))}
		}
		stored, now, outdated := map[string]*entry{}, map[string]*entry{}, []string{}
		for i := range 8 {
			id := fmt.Sprint(i)
			stored[id] = entries()
			now[id] = stored[id]
			if random.IntN(3) == 0 {
				outdated, now[id] = append(outdated, id), entries()
			}
		}
		descending, limit := random.IntN(2) == 0, 1+random.IntN(4)
		sorted := func(of map[string]*entry) (out []*v.ListedRow) {
			for id, e := range of {
				if e != nil {
					out = append(out, v.ListedRow_builder{StreamId: id, Sort: e.sort, Data: []byte(e.data)}.Build())
				}
			}
			slices.SortFunc(out, func(a, b *v.ListedRow) int {
				n := strings.Compare(a.GetSort()+a.GetStreamId(), b.GetSort()+b.GetStreamId())
				if descending {
					return -n
				}
				return n
			})
			return out
		}
		var made []*v.StreamRow
		for _, id := range outdated {
			row := v.RowChange_builder{Indexes: []string{"by"}}.Build()
			if e := now[id]; e != nil {
				row.SetData([]byte(e.data))
				row.SetKeys([]*v.RowKey{v.RowKey_builder{Index: "by", Value: "x", Sort: e.sort}.Build()})
			}
			made = append(made, v.StreamRow_builder{StreamId: id, Row: row}.Build())
		}
		all, want := sorted(stored), sorted(now)
		req := v.ListRowsRequest_builder{Index: "by", Value: "x", Descending: descending, Limit: int32(limit)}.Build()
		var got []*v.ListedRow
		for {
			from := 0
			if req.HasAfter() {
				key := req.GetAfter().GetSort() + req.GetAfter().GetStreamId()
				for from < len(all) && (all[from].GetSort()+all[from].GetStreamId() <= key) != descending || from < len(all) && all[from].GetSort()+all[from].GetStreamId() == key {
					from++
				}
			}
			to := min(len(all), from+limit)
			rows, next := overlay(req, v.ListRowsResponse_builder{Rows: all[from:to], More: to < len(all)}.Build(), made)
			if len(rows) > limit {
				t.Fatalf("round %d: %d rows on a page of %d", round, len(rows), limit)
			}
			got = append(got, rows...)
			if next == nil {
				break
			}
			req.SetAfter(next)
		}
		if !slices.EqualFunc(got, want, func(a, b *v.ListedRow) bool { return proto.Equal(a, b) }) {
			t.Fatalf("round %d: the pages have %v, want %v", round, got, want)
		}
	}
}

func TestChangedValues(t *testing.T) {
	row := func(version, value, data string) *v.RowChange {
		r := v.RowChange_builder{List: "open", Version: version, Data: []byte(data)}.Build()
		if value != "" {
			r.SetKeys([]*v.RowKey{v.RowKey_builder{Index: "customer", Value: value}.Build()})
		}
		return r
	}
	second := func(r *v.RowChange) *v.RowChange { r.SetStreamIndex(1); return r }
	rows := func(r ...*v.RowChange) []*v.RowChange { return r }
	ann, bob := valueRef("open", "customer", "ann"), valueRef("open", "customer", "bob")
	for name, c := range map[string]struct {
		former, rows []*v.RowChange
		decided      []store.StreamRef
		want         []store.StreamRef
	}{
		"new":                {former: rows(nil), rows: rows(row("2", "ann", "a")), want: []store.StreamRef{ann}},
		"gone":               {former: rows(row("2", "ann", "a")), rows: rows(row("2", "", "")), want: []store.StreamRef{ann}},
		"moved":              {former: rows(row("2", "ann", "a")), rows: rows(row("2", "bob", "a")), want: []store.StreamRef{ann, bob}},
		"decided on":         {former: rows(row("2", "ann", "a")), rows: rows(row("2", "bob", "a")), decided: []store.StreamRef{ann}, want: []store.StreamRef{bob}},
		"left out":           {former: rows(row("2", "ann", "a"))},
		"the same":           {former: rows(row("2", "ann", "a")), rows: rows(row("2", "ann", "a"))},
		"for a former list":  {former: rows(row("2", "ann", "a")), rows: rows(row("2", "ann", "a"), row("1", "ann", "other"))},
		"another stream":     {former: rows(row("2", "ann", "a"), second(row("2", "bob", "b"))), rows: rows(second(row("2", "", ""))), want: []store.StreamRef{bob}},
		"nothing in no list": {former: rows(nil), rows: rows(row("2", "", ""))},
	} {
		if got := changedValues(c.former, c.rows, c.decided); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q; want %q", name, got, c.want)
		}
	}
}
