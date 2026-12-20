//go:build fdb

package foundationdb

import (
	"context"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

func (s *localStore) ReportFailure(ctx context.Context, name string, f store.Failure) (out store.Failure, paused bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = store.Failure{}
		paused = name != "" && t.paused(name)
		if paused || f.Key.Seq > 0 && t.position(f.Name, f.Key.Shard) >= f.Key.Seq {
			return nil
		}
		k := t.key("failure", f.Name, f.Key.Shard)
		var old store.Failure
		now := time.Now().UTC()
		if t.get(k, &old) && old.Stopped && !f.Stopped {
			return nil
		}
		out = f
		out.Since = now
		out.UpdatedAt = now
		if old.Key == f.Key && !old.Since.IsZero() {
			out.Since = old.Since
		}
		t.put(k, out)
		return nil
	})
	return
}

func (s *localStore) Failures(ctx context.Context) (out []store.Failure, err error) {
	err = s.run(ctx, func(t *transaction) error { out = list[store.Failure](t, t.key("failure")); return nil })
	return
}

func (s *localStore) Paused(ctx context.Context) (out []string, err error) {
	err = s.run(ctx, func(t *transaction) error { out = list[string](t, t.key("paused")); return nil })
	return
}

func (s *localStore) Pause(ctx context.Context, name, actor string) error {
	return s.run(ctx, func(t *transaction) error {
		if t.paused(name) {
			return store.ErrPaused
		}
		t.put(t.key("paused", name), name)
		t.clearRange(t.key("failure", name))
		t.instant(store.RequestPause, name, store.EventKey{}, actor)
		t.signal(coord.NoticeResumed)
		return nil
	})
}

func (s *localStore) Unpause(ctx context.Context, name, actor string) error {
	return s.run(ctx, func(t *transaction) error {
		if !t.paused(name) {
			return store.ErrNotPaused
		}
		t.clear(t.key("paused", name))
		t.instant(store.RequestResume, name, store.EventKey{}, actor)
		t.signal(coord.NoticeResumed)
		return nil
	})
}

type skip struct {
	Name string
	store.Skipped
}

func (s *localStore) Skip(ctx context.Context, w store.Writer, name string, key store.EventKey, reason string) error {
	t := w.(*transaction)
	t.put(t.key("skip", key, name), skip{name, store.Skipped{Key: key, Error: reason, RecordedAt: time.Now().UTC()}})
	return ctx.Err()
}

func (s *localStore) Skipped(ctx context.Context, name string) (out []store.Skipped, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		for _, v := range list[skip](t, t.key("skip")) {
			if v.Name == name {
				out = append(out, v.Skipped)
			}
		}
		slices.SortStableFunc(out, func(a, b store.Skipped) int { return a.RecordedAt.Compare(b.RecordedAt) })
		return nil
	})
	return
}

func (s *localStore) RetryReaction(ctx context.Context, name string, key store.EventKey, react store.RetryFunc) error {
	// Serialize retries of the same skipped event across operators. The
	// comparison below still fences a replacement if the lease is lost.
	for {
		lease, ok, err := s.AcquireLease(ctx, "retry/"+key.String()+"/"+name)
		if err != nil {
			return err
		}
		if ok {
			defer func() { _ = lease.Release(context.Background()) }()
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	var rec store.Record
	var before skip
	var exists bool
	err := s.run(ctx, func(t *transaction) error {
		if !t.get(t.key("skip", key, name), &before) {
			return store.ErrNotSkipped
		}
		exists = t.get(t.key("log", key), &rec)
		return nil
	})
	if err != nil {
		return err
	}
	var write func(context.Context, store.Writer) error
	if exists {
		write, err = react(ctx, rec)
	}
	if err != nil {
		return err
	}
	return s.run(ctx, func(t *transaction) error {
		k := t.key("skip", key, name)
		var cur skip
		if !t.get(k, &cur) || before != cur {
			return store.ErrNotSkipped
		}
		t.clear(k)
		if !exists {
			return s.ForgetSteps(ctx, t, name, key)
		}
		if write != nil {
			return write(ctx, t)
		}
		return nil
	})
}

func (s *localStore) SkipReaction(ctx context.Context, name string, key store.EventKey, actor string) error {
	return s.run(ctx, func(t *transaction) error {
		if t.paused(name) {
			return store.ErrNotFailing
		}
		for _, f := range list[store.Failure](t, t.key("failure", name)) {
			if f.Key.IsZero() || !key.IsZero() && key != f.Key || t.position(name, f.Key.Shard) >= f.Key.Seq {
				continue
			}
			if err := s.Skip(ctx, t, name, f.Key, f.Error); err != nil {
				return err
			}
			t.advance(name, f.Key.Shard, f.Key.Seq)
			t.instant(store.RequestSkipFailed, name, f.Key, actor)
			t.signal(coord.NoticeResumed)
			return nil
		}
		return store.ErrNotFailing
	})
}
