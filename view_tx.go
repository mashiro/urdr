package urdr

import (
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// ViewTx collects typed mutations for a batch of events in a View handler.
// Read-modify-write calls (Update / UpdateIfExists) are automatically
// prefetched in one query, folded in memory in event order, and flushed in
// one batched upsert/delete.
type ViewTx[V proto.Message] struct {
	ops []viewOp[V]
}

type viewOpKind int

const (
	viewPut viewOpKind = iota
	viewUpdate
	viewUpdateIfExists
)

type viewOp[V proto.Message] struct {
	kind   viewOpKind
	key    string
	val    V
	update func(V) V
}

// Put writes val at key (or deletes key if val is nil/invalid).
func (w *ViewTx[V]) Put(key string, val V) {
	w.ops = append(w.ops, viewOp[V]{kind: viewPut, key: key, val: val})
}

// Update modifies the row at key (passing a fresh zero message if key does
// not exist yet). Returning nil deletes the row.
func (w *ViewTx[V]) Update(key string, fn func(cur V) V) {
	w.ops = append(w.ops, viewOp[V]{kind: viewUpdate, key: key, update: fn})
}

// UpdateIfExists modifies the row at key only if it already exists. Returning
// nil deletes the row.
func (w *ViewTx[V]) UpdateIfExists(key string, fn func(cur V) V) {
	w.ops = append(w.ops, viewOp[V]{kind: viewUpdateIfExists, key: key, update: fn})
}

// Delete deletes the row at key.
func (w *ViewTx[V]) Delete(key string) {
	var zero V
	w.Put(key, zero)
}

// prefetchKeys returns keys whose first operation needs the stored row.
func (w *ViewTx[V]) prefetchKeys() []string {
	seen := make(map[string]bool)
	var keys []string
	for _, op := range w.ops {
		if seen[op.key] {
			continue
		}
		seen[op.key] = true
		if op.kind == viewUpdate || op.kind == viewUpdateIfExists {
			keys = append(keys, op.key)
		}
	}
	return keys
}

// fold runs callbacks in event order and emits each changed key once.
func (w *ViewTx[V]) fold(rows map[string][]byte, m *store.ViewMutation, indexes []ViewIndexDecl[V]) error {
	// A missing key is untouched. A present key with a nil value was deleted.
	changes := make(map[string]V)
	var order []string
	for _, op := range w.ops {
		cur, changed := changes[op.key]
		var next V
		switch op.kind {
		case viewPut:
			next = op.val
		case viewUpdate, viewUpdateIfExists:
			if data, ok := rows[op.key]; !changed && ok {
				cur = newProto[V]()
				if err := proto.Unmarshal(data, cur); err != nil {
					return err
				}
			}
			if !cur.ProtoReflect().IsValid() {
				if op.kind == viewUpdateIfExists {
					continue
				}
				cur = newProto[V]()
			}
			next = op.update(cur)
		}
		if !changed {
			order = append(order, op.key)
		}
		changes[op.key] = next
	}
	for _, key := range order {
		if err := appendViewRow(m, key, changes[key], indexes); err != nil {
			return err
		}
	}
	return nil
}
