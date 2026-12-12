package urdr

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/mashiro/urdr/store"
)

func TestViewTxPrefetchAndDeleteWithinBatch(t *testing.T) {
	t.Parallel()
	var w ViewTx[*wrapperspb.Int32Value]
	increment := func(cur *wrapperspb.Int32Value) *wrapperspb.Int32Value {
		return wrapperspb.Int32(cur.GetValue() + 1)
	}
	w.Put("new", wrapperspb.Int32(1))
	w.Update("new", increment)
	w.Delete("removed")
	w.UpdateIfExists("removed", increment)
	w.Update("existing", func(cur *wrapperspb.Int32Value) *wrapperspb.Int32Value {
		if cur.GetValue() != 42 {
			t.Errorf("stored value = %d, want 42", cur.GetValue())
		}
		return nil
	})
	w.UpdateIfExists("existing", increment)
	w.Update("existing", increment)
	w.UpdateIfExists("missing", increment)

	if keys := w.prefetchKeys(); !slices.Equal(keys, []string{"existing", "missing"}) {
		t.Fatalf("prefetch keys = %v, want existing and missing", keys)
	}
	data, err := proto.Marshal(wrapperspb.Int32(42))
	if err != nil {
		t.Fatal(err)
	}
	var m store.ViewMutation
	if err := w.fold(map[string][]byte{"existing": data}, &m, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.Deletes, []string{"removed"}) || len(m.Upserts) != 2 {
		t.Fatalf("unexpected writes: %+v", m)
	}
	for i, want := range []struct {
		key   string
		value int32
	}{{"new", 2}, {"existing", 1}} {
		row := m.Upserts[i]
		var got wrapperspb.Int32Value
		if err := proto.Unmarshal(row.Data, &got); err != nil {
			t.Fatal(err)
		}
		if row.Key != want.key || got.GetValue() != want.value {
			t.Errorf("upsert %d = %q %d, want %q %d", i, row.Key, got.GetValue(), want.key, want.value)
		}
	}
}
