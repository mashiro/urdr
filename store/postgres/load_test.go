package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"testing"

	"github.com/mashiro/urdr/store"
)

// collect gathers records from an iterator into a slice.
func collect[R any](records iter.Seq2[R, error]) ([]R, error) {
	var rs []R
	for r, err := range records {
		if err != nil {
			return nil, err
		}
		rs = append(rs, r)
	}
	return rs, nil
}

func TestLoadingDataOnlyReadsTheVersionsAndData(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, _ := tracedStore(t)
	for i := range 3 {
		if _, err := st.AppendBatch(ctx, keyedAppend("1", uint64(i), fmt.Sprint(i), "added")); err != nil {
			t.Fatal(err)
		}
	}
	ref := store.StreamRef{Type: "cart", ID: "1"}
	all, err := collect(st.Load(ctx, ref, store.Range{After: 1}))
	if err != nil {
		t.Fatal(err)
	}
	bare, err := collect(st.Load(ctx, ref, store.Range{After: 1, DataOnly: true}))
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || len(bare) != 2 {
		t.Fatalf("loaded %d and %d events, want 2 each", len(all), len(bare))
	}
	for i, r := range bare {
		if r.Stream != ref || r.Version != all[i].Version || !bytes.Equal(r.Data, all[i].Data) ||
			r.Metadata != (store.Metadata{}) || r.TraceContext != "" || !r.RecordedAt.IsZero() {
			t.Errorf("data-only record %d = %+v, want only version/data without metadata or RecordedAt", i, r)
		}
	}
}

func TestLoadingStopsReadingWhenTheLoopEnds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, _ := tracedStore(t)
	for i := range 3 {
		if _, err := st.AppendBatch(ctx, keyedAppend("1", uint64(i), fmt.Sprint(i), "added")); err != nil {
			t.Fatal(err)
		}
	}
	ref := store.StreamRef{Type: "cart", ID: "1"}
	// More loops than the pool has connections: one not given back when
	// its loop breaks would leave the last ones waiting for a connection.
	for i := range 20 {
		var versions []uint64
		for r, err := range st.Load(ctx, ref, store.Range{}) {
			if err != nil {
				t.Fatalf("loop %d: %v", i, err)
			}
			versions = append(versions, r.Version)
			break
		}
		if len(versions) != 1 || versions[0] != 1 {
			t.Fatalf("loop %d read versions %v, want 1 alone", i, versions)
		}
	}
	// A failure is the last pair.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	n := 0
	for r, err := range st.Load(canceled, ref, store.Range{}) {
		n++
		if err == nil || r.Version != 0 {
			t.Errorf("pair %d = %+v, %v; want a zero record and the failure", n, r, err)
		}
	}
	if n != 1 {
		t.Errorf("a canceled load gave %d pairs, want 1", n)
	}
}
