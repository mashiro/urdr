//go:build fdb

package foundationdb

import (
	"cmp"
	"context"
	"iter"
	"maps"
	"slices"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/store"
)

func (t *transaction) records(prefix tuple.Tuple, r store.Range) []store.Record {
	begin, end := prefix.FDBRangeKeys()
	if r.After > 0 {
		begin = fdb.Key(append(append(slices.Clone(prefix), r.After).Pack(), 0))
	}
	if r.Before > 0 {
		end = append(slices.Clone(prefix), r.Before)
	}
	if r.Before != 0 && r.After >= r.Before {
		return nil
	}
	rows := t.db.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Limit: max(r.Limit, 0), Reverse: r.Newest}).GetSliceOrPanic()
	records := make([]store.Record, len(rows))
	for i, row := range rows {
		t.decode(row.Key, row.Value, &records[i])
	}
	return records
}

func (s *localStore) Load(ctx context.Context, ref store.StreamRef, r store.Range) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		var rs []store.Record
		err := s.run(ctx, func(t *transaction) error { rs = t.records(t.key("history", ref), r); return nil })
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		for _, rec := range rs {
			if !yield(rec, nil) {
				return
			}
		}
	}
}

func (t *transaction) snapshot(ref store.StreamRef, v string, up uint64) (store.Snapshot, bool) {
	var snap store.Snapshot
	if t.get(t.key("snapshot", ref, v), &snap) && (up == 0 || snap.Version <= up) {
		return snap, true
	}
	return store.Snapshot{}, false
}

func (s *localStore) LoadSnapshot(ctx context.Context, ref store.StreamRef, v string, up uint64) (snap store.Snapshot, ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error { snap, ok = t.snapshot(ref, v, up); return nil })
	return
}

func (s *localStore) LoadFromSnapshot(ctx context.Context, ref store.StreamRef, v string, up uint64) (snap store.Snapshot, ok bool, rs []store.Record, err error) {
	err = s.run(ctx, func(t *transaction) error {
		snap, ok = t.snapshot(ref, v, up)
		r := store.Range{After: snap.Version}
		if up > 0 {
			r.Before = up + 1
		}
		rs = t.records(t.key("history", ref), r)
		return nil
	})
	return
}

func (s *localStore) Event(ctx context.Context, k store.EventKey) (r store.Record, err error) {
	err = s.run(ctx, func(t *transaction) error {
		if !t.get(t.key("log", k), &r) {
			return store.ErrUnknownPosition
		}
		return nil
	})
	return
}

func (s *localStore) Streams(ctx context.Context, f store.StreamFilter) (out []store.StreamInfo, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		for _, h := range list[streamHead](t, t.key("stream", f.Type)) {
			if !h.Deleted && h.Stream.ID > f.After && strings.HasPrefix(h.Stream.ID, f.Prefix) {
				out = append(out, h.StreamInfo)
				if len(out) == f.Limit {
					break
				}
			}
		}
		return nil
	})
	return
}

func (t *transaction) heads() []uint64 {
	ns := make([]uint64, t.s.shards)
	futures := make([]fdb.FutureByteSlice, len(ns))
	for i := range ns {
		futures[i] = t.db.Get(t.key("head", i))
	}
	for i, f := range futures {
		if b := f.MustGet(); b != nil {
			t.decode(nil, b, &ns[i])
		}
	}
	return ns
}

func (s *localStore) ShardHeads(ctx context.Context) (heads []uint64, err error) {
	err = s.run(ctx, func(t *transaction) error { heads = t.heads(); return nil })
	return
}

func (s *localStore) ReadShardAfter(ctx context.Context, sh int16, after uint64, limit int) (rs []store.Record, err error) {
	if limit <= 0 {
		return nil, nil
	}
	err = s.run(ctx, func(t *transaction) error {
		rs = t.records(t.key("log", sh), store.Range{After: after, Limit: limit})
		return nil
	})
	return
}

func (s *localStore) ReadAfter(ctx context.Context, c store.Cursor, shards []int16, n int) ([]store.Record, store.Cursor, error) {
	return s.page(ctx, c, shards, n, false)
}

func (s *localStore) ReadLatest(ctx context.Context, n int) ([]store.Record, store.Cursor, error) {
	return s.page(ctx, nil, nil, n, true)
}

func (s *localStore) page(ctx context.Context, c store.Cursor, shards []int16, n int, latest bool) (out []store.Record, next store.Cursor, err error) {
	err = s.run(ctx, func(t *transaction) error {
		heads := t.heads()
		next = store.Cursor{}
		maps.Copy(next, c)
		out = nil
		for sh, v := range c {
			if sh < 0 || int(sh) >= len(heads) || v > heads[sh] {
				return store.ErrUnknownPosition
			}
		}
		lanes := make([][]store.Record, len(heads))
		for i, h := range heads {
			sh := int16(i)
			if latest && h > 0 {
				next[sh] = h
			}
			if n > 0 && h > c[sh] && (len(shards) == 0 || slices.Contains(shards, sh)) {
				lanes[i] = t.records(t.key("log", sh), store.Range{After: c[sh], Limit: n, Newest: latest})
			}
		}
		for len(out) < n {
			pick := -1
			for i, rs := range lanes {
				if len(rs) == 0 {
					continue
				}
				if pick < 0 {
					pick = i
					continue
				}
				order := cmp.Or(rs[0].StoredAt.Compare(lanes[pick][0].StoredAt), cmp.Compare(i, pick))
				if (order < 0) != latest {
					pick = i
				}
			}
			if pick < 0 {
				break
			}
			r := lanes[pick][0]
			lanes[pick] = lanes[pick][1:]
			out = append(out, r)
			if !latest {
				next[r.Shard] = r.Seq
			}
		}
		if latest {
			slices.Reverse(out)
		}
		return nil
	})
	return
}
