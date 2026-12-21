package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/mashiro/urdr/store"
)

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
	all, err := store.Collect(st.Load(ctx, ref, store.Range{After: 1}))
	if err != nil {
		t.Fatal(err)
	}
	bare, err := store.Collect(st.Load(ctx, ref, store.Range{After: 1, DataOnly: true}))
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

// The state at a version the process keeps the stream's events of is built
// from them: the events up to a version do not change. The latest state,
// and a version beyond the events kept, are read.

func TestHistoryScopesAnOlderLocalCause(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := tracedStore(t)
	first, err := db.AppendBatch(ctx, keyedAppend("1", 0, "first", "added"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.AppendBatch(ctx, keyedAppend("1", 1, "second", "added")); err != nil {
		t.Fatal(err)
	}
	cause := first[0].Key().String()
	if _, err = db.TestPool().Exec(ctx, "UPDATE urdr_events SET caused_by=$1 WHERE version=2", cause); err != nil {
		t.Fatal(err)
	}
	got, err := store.Collect(db.Load(ctx, store.StreamRef{Type: "cart", ID: "1"}, store.Range{After: 1}))
	if err != nil || len(got) != 1 || got[0].Metadata.CausedBy != store.ScopePosition(db.TestSource(), cause) {
		t.Fatalf("history = %+v, %v", got, err)
	}
}
