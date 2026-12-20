//go:build fdb

package foundationdb

import (
	"context"
	"time"

	"github.com/mashiro/urdr/store"
)

type streamHead struct {
	store.StreamInfo
	Last    store.EventKey
	Deleted bool
}
type decision struct {
	Outcome store.Outcome
	At      time.Time
}
type claim struct{ Namespace, Value string }

func (t *transaction) head(ref store.StreamRef) streamHead {
	var h streamHead
	t.get(t.key("stream", ref), &h)
	return h
}
func (t *transaction) outcome(key string, d time.Duration) (store.Outcome, bool) {
	var o decision
	if !t.get(t.key("outcome", key), &o) || d > 0 && time.Since(o.At) >= d {
		return store.Outcome{}, false
	}
	return o.Outcome, true
}
func (t *transaction) reserve(o *store.Outcome, d time.Duration) error {
	if o != nil {
		if prev, ok := t.outcome(o.Key, d); ok {
			return &store.DuplicateCommandError{Outcome: prev}
		}
	}
	return nil
}
func (s *localStore) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Writer, []store.Record) error) ([]store.Record, error) {
	var records []store.Record
	err := s.run(ctx, func(t *transaction) error {
		records = nil
		if err := t.reserve(a.Outcome, a.Retention); err != nil {
			return err
		}
		var keys []store.EventKey
		for _, w := range a.Writes {
			h := t.head(w.Stream)
			if h.Deleted {
				return store.ErrDeleted
			}
			if h.Version != w.Expected {
				return store.ErrVersionConflict
			}
			if len(w.Events) == 0 {
				continue
			}
			sh := store.Shard(w.Stream, s.shards)
			k := t.key("head", sh)
			seq := t.number(k)
			now := time.Now().UTC()
			for _, event := range w.Events {
				seq++
				h.Version++
				r := store.Record{Stream: w.Stream, Version: h.Version, Shard: sh, Seq: seq, Case: event.Case, Data: event.Data, RecordedAt: now, StoredAt: now, Metadata: a.Metadata, TraceContext: a.TraceContext}
				t.put(t.key("log", r.Key()), r)
				t.put(t.key("history", w.Stream, h.Version), r)
				r.Decoded = event.Decoded
				records = append(records, r)
				keys = append(keys, r.Key())
				h.Last = r.Key()
			}
			h.Stream = w.Stream
			h.UpdatedAt = now
			t.put(t.key("stream", w.Stream), h)
			t.put(k, seq)
		}
		for _, u := range a.Uniques {
			if err := t.unique(u); err != nil {
				return err
			}
		}
		for _, sw := range a.Snapshots {
			k := t.key("snapshot", sw.Stream, sw.StateVersion)
			var old store.Snapshot
			if !t.get(k, &old) || old.Version < sw.Snapshot.Version {
				t.put(k, sw.Snapshot)
			}
		}
		if inline != nil {
			if err := inline(ctx, t, records); err != nil {
				return err
			}
		}
		if a.Outcome != nil {
			o := *a.Outcome
			o.Token = store.FormatToken(keys...)
			t.put(t.key("outcome", o.Key), decision{o, time.Now().UTC()})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}
func (s *localStore) Reject(ctx context.Context, o store.Outcome, at []store.StreamVersion, d time.Duration) error {
	return s.run(ctx, func(t *transaction) error {
		if err := t.reserve(&o, d); err != nil {
			return err
		}
		for _, v := range at {
			if t.head(v.Stream).Version != v.Version {
				return store.ErrVersionConflict
			}
		}
		t.put(t.key("outcome", o.Key), decision{o, time.Now().UTC()})
		return nil
	})
}
func (s *localStore) Outcome(ctx context.Context, key string, d time.Duration) (o store.Outcome, ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error { o, ok = t.outcome(key, d); return nil })
	return
}
func (s *localStore) Purge(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	return s.run(ctx, func(t *transaction) error {
		for _, o := range list[decision](t, t.key("outcome")) {
			if time.Since(o.At) >= d {
				t.db.Clear(t.key("outcome", o.Outcome.Key))
			}
		}
		return nil
	})
}
func (s *localStore) LookupUnique(ctx context.Context, ns, v string) (ref store.StreamRef, ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error { ok = t.get(t.key("unique", ns, v), &ref); return nil })
	return
}
func (t *transaction) release(ref store.StreamRef, ns, v string) {
	k := t.key("unique", ns, v)
	var owner store.StreamRef
	if t.get(k, &owner) && owner == ref {
		t.db.Clear(k)
		t.db.Clear(t.key("claim", ref, ns, v))
	}
}
func (t *transaction) unique(u store.UniqueOp) error {
	if u.ReleaseAll {
		for _, c := range list[claim](t, t.key("claim", u.Stream, u.Namespace)) {
			t.release(u.Stream, c.Namespace, c.Value)
		}
	}
	for _, v := range u.Release {
		t.release(u.Stream, u.Namespace, v)
	}
	for _, v := range u.Claim {
		k := t.key("unique", u.Namespace, v)
		var owner store.StreamRef
		if t.get(k, &owner) && owner != u.Stream {
			return errTaken
		}
		t.put(k, u.Stream)
		t.put(t.key("claim", u.Stream, u.Namespace, v), claim{u.Namespace, v})
	}
	return nil
}
func (s *localStore) Delete(ctx context.Context, ref store.StreamRef, followers []string) error {
	return s.run(ctx, func(t *transaction) error {
		h := t.head(ref)
		if h.Deleted {
			return nil
		}
		for _, name := range followers {
			if t.position(name, h.Last.Shard) < h.Last.Seq {
				return store.ErrBehind
			}
		}
		for _, c := range list[claim](t, t.key("claim", ref)) {
			t.release(ref, c.Namespace, c.Value)
		}
		for _, r := range list[store.Record](t, t.key("history", ref)) {
			t.db.Clear(t.key("log", r.Key()))
			t.db.ClearRange(t.key("step", r.Key()))

		}
		t.db.ClearRange(t.key("history", ref))
		t.db.ClearRange(t.key("snapshot", ref))
		t.put(t.key("stream", ref), streamHead{Deleted: true})
		return nil
	})
}
