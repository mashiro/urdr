//go:build fdb

package foundationdb

import (
	"context"
	"errors"
	"slices"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

func (t *transaction) position(name string, sh int16) uint64 {
	return t.number(t.key("position", name, sh))
}

func (t *transaction) paused(name string) bool {
	var v string
	return t.get(t.key("paused", name), &v)
}

func (s *localStore) Seed(ctx context.Context, names map[string]bool) error {
	return s.run(ctx, func(t *transaction) error {
		for name, newOnly := range names {
			if len(t.rows(t.key("position", name))) != 0 {
				continue
			}
			for sh := range s.shards {
				var seq uint64
				if newOnly {
					seq = t.number(t.key("head", sh))
				}
				t.put(t.key("position", name, sh), seq)
			}
		}
		return nil
	})
}

func (s *localStore) FollowerPositions(ctx context.Context, name string, shards []int16) (out []store.FollowerPosition, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		paused := t.paused(name)
		for i, h := range t.heads() {
			sh := int16(i)
			if slices.Contains(shards, sh) {
				out = append(out, store.FollowerPosition{Shard: sh, Head: h, Seq: t.position(name, sh), Paused: paused})
			}
		}
		return nil
	})
	return
}

func (s *localStore) BehindShards(ctx context.Context, name string, shards []int16) (out []int16, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		for i, h := range t.heads() {
			sh := int16(i)
			if (len(shards) == 0 || slices.Contains(shards, sh)) && h > t.position(name, sh) {
				out = append(out, sh)
			}
		}
		return nil
	})
	return
}

func (s *localStore) Reached(ctx context.Context, name string, keys []store.EventKey) (ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		ok = true
		for _, k := range keys {
			if k.Shard < 0 || int(k.Shard) >= s.shards || k.Seq > t.number(t.key("head", k.Shard)) {
				return store.ErrUnknownPosition
			}
			if k.Seq > t.position(name, k.Shard) {
				ok = false
			}
		}
		return nil
	})
	return
}

func (s *localStore) Progress(ctx context.Context, name string) (p store.Progress, err error) {
	err = s.run(ctx, func(t *transaction) error {
		p = store.Progress{}
		for i, h := range t.heads() {
			sh := int16(i)
			v := t.position(name, sh)
			p.TotalEvents += v
			p.Behind += h - v
			if v < h {
				rs := t.records(t.key("log", sh), store.Range{After: v, Limit: 1})
				if len(rs) > 0 && (p.Oldest.IsZero() || rs[0].RecordedAt.Before(p.Oldest)) {
					p.Oldest = rs[0].RecordedAt
				}
			}
		}
		return nil
	})
	return
}

func (t *transaction) advance(name string, sh int16, to uint64) {
	t.put(t.key("position", name, sh), to)
	k := t.key("failure", name, sh)
	var f store.Failure
	if t.get(k, &f) && f.Key.Seq <= to {
		t.clear(k)
	}
	t.signal(coord.NoticeAdvanced)
}

func (s *localStore) PassShard(ctx context.Context, name string, sh int16, from, to uint64) (passed bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		var pos uint64
		passed = !t.paused(name) && t.get(t.key("position", name, sh), &pos) && pos == from && to > from && to <= t.number(t.key("head", sh))
		if passed {
			t.advance(name, sh, to)
		}
		return nil
	})
	return
}

func (s *localStore) ReactShard(ctx context.Context, name string, sh int16, n int, react store.ReactFunc) (int, int, bool, error) {
	if n <= 0 {
		return 0, 0, false, nil
	}
	var rs []store.Record
	var steps []store.Step
	var from uint64
	var paused bool
	err := s.run(ctx, func(t *transaction) error {
		paused = t.paused(name)
		if paused {
			return nil
		}
		from = t.position(name, sh)
		rs = t.records(t.key("log", sh), store.Range{After: from, Limit: n})
		steps = nil
		for _, r := range rs {
			steps = append(steps, list[store.Step](t, t.key("step", r.Key(), name))...)
		}
		return nil
	})
	if err != nil || paused || len(rs) == 0 {
		return 0, 0, paused, err
	}
	done, paused, err := s.react(ctx, name, sh, from, rs, steps, react)
	return len(rs), done, paused, err
}

func (s *localStore) ReactRecords(ctx context.Context, name string, sh int16, from uint64, rs []store.Record, react store.ReactFunc) (done int, paused bool, err error) {
	return s.react(ctx, name, sh, from, rs, nil, react)
}

var errMoved = errors.New("follower advanced")

func (s *localStore) react(ctx context.Context, name string, sh int16, from uint64, rs []store.Record, steps []store.Step, react store.ReactFunc) (done int, paused bool, err error) {
	if len(rs) > 0 {
		_, span := (*s.tracer.Load()).Start(ctx, "urdr.fdb.react")
		defer span.End()
	}
	for done < len(rs) {
		n, write, cause := react(ctx, rs[done:], steps)
		if n == 0 {
			return done, false, cause
		}
		if n < 0 || n > len(rs)-done {
			return done, false, errors.New("invalid reaction count")
		}
		to := rs[done+n-1].Seq
		commit, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
		err = s.run(commit, func(t *transaction) error {
			paused = t.paused(name)
			if write != nil {
				if err := write(commit, t); err != nil {
					return err
				}
			}
			if t.position(name, sh) != from {
				return errMoved
			}
			t.advance(name, sh, to)
			return nil
		})
		cancel()
		if errors.Is(err, errMoved) {
			return done, false, cause
		}
		if err != nil {
			return
		}
		for len(steps) > 0 && steps[0].Key.Seq <= to {
			steps = steps[1:]
		}
		done += n
		from = to
		if paused || cause != nil {
			return done, paused, cause
		}
	}
	return
}

func (s *localStore) Steps(ctx context.Context, name string, key store.EventKey) (out []store.Step, err error) {
	err = s.run(ctx, func(t *transaction) error { out = list[store.Step](t, t.key("step", key, name)); return nil })
	return
}

func (s *localStore) RecordStep(ctx context.Context, step store.Step) (out store.Step, err error) {
	err = s.run(ctx, func(t *transaction) error {
		k := t.key("step", step.Key, step.Reactor, step.Name)
		if !t.get(k, &out) {
			t.put(k, step)
			out = step
		}
		return nil
	})
	return
}

func (s *localStore) ForgetSteps(ctx context.Context, w store.Writer, name string, key store.EventKey) error {
	t := w.(*transaction)
	t.clearRange(t.key("step", key, name))
	return ctx.Err()
}
