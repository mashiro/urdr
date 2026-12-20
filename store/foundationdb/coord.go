//go:build fdb

package foundationdb

import (
	"context"
	"crypto/rand"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

type member struct {
	Worker store.Worker
	Until  time.Time
}

func (s *localStore) HeartbeatWorker(ctx context.Context, scope string, w store.Worker, ttl time.Duration) (out []store.Worker, err error) {
	err = s.run(ctx, func(t *transaction) error {
		now := time.Now().UTC()
		k := t.key("member", scope, w.ID)
		if ttl <= 0 {
			t.clear(k)
		} else {
			t.put(k, member{w, now.Add(ttl)})
		}
		out = nil
		for _, m := range list[member](t, t.key("member", scope)) {
			if m.Until.After(now) {
				out = append(out, m.Worker)
			} else {
				t.clear(t.key("member", scope, m.Worker.ID))
			}
		}
		return nil
	})
	return
}

type lease struct {
	s        *localStore
	name, id string
	lost     chan struct{}
	once     sync.Once
}

type holder struct {
	ID    string
	Until time.Time
}

func (l *lease) Lost() <-chan struct{} { return l.lost }
func (l *lease) stop()                 { l.once.Do(func() { close(l.lost) }) }
func (l *lease) Release(ctx context.Context) error {
	l.stop()
	return l.s.run(ctx, func(t *transaction) error {
		k := t.key("lease", l.name)
		var h holder
		if t.get(k, &h) && h.ID == l.id {
			t.clear(k)
		}
		return nil
	})
}

func (l *lease) take(ctx context.Context, renew bool) (ok bool, err error) {
	err = l.s.run(ctx, func(t *transaction) error {
		k := t.key("lease", l.name)
		var h holder
		active := t.get(k, &h) && h.Until.After(time.Now())
		ok = (!renew && !active) || (active && h.ID == l.id)
		if ok {
			t.put(k, holder{l.id, time.Now().UTC().Add(20 * time.Second)})
		}
		return nil
	})
	return
}

func (s *localStore) AcquireLease(ctx context.Context, name string) (coord.Lease, bool, error) {
	l := &lease{s: s, name: name, id: rand.Text(), lost: make(chan struct{})}
	ok, err := l.take(ctx, false)
	if err != nil || !ok {
		return nil, false, err
	}
	go func() {
		defer l.stop()
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-l.lost:
				return
			case <-ticker.C:
				if ok, err := l.take(context.Background(), true); !ok || err != nil {
					return
				}
			}
		}
	}()
	return l, true, nil
}

func (s *localStore) SeenHeads() []uint64 {
	if p := s.heads.Load(); p != nil {
		return slices.Clone(*p)
	}
	return nil
}

func (s *localStore) Listen(ctx context.Context, notify func(coord.Notice)) error {
	var previousHeads []uint64
	var prev [coord.NoticeRequested + 1]string
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for first := true; ; first = false {
		var heads []uint64
		var cur [coord.NoticeRequested + 1]string
		err := s.run(ctx, func(t *transaction) error {
			heads = t.heads()
			for n := coord.NoticeAdvanced; n <= coord.NoticeRequested; n++ {
				cur[n] = string(t.db.Get(t.key("notice", int(n))).MustGet())
			}
			return nil
		})
		if err != nil {
			return err
		}
		// Concurrent listeners may complete out of order. Never regress the
		// high-water mark already advertised to an engine.
		for {
			old := s.heads.Load()
			if old != nil {
				for i, n := range *old {
					heads[i] = max(heads[i], n)
				}
			}
			if s.heads.CompareAndSwap(old, &heads) {
				break
			}
		}
		if first {
			notify(coord.NoticeListening)
		} else {
			if !slices.Equal(previousHeads, heads) {
				notify(coord.NoticeEvents)
			}
			for n := coord.NoticeAdvanced; n <= coord.NoticeRequested; n++ {
				if cur[n] != prev[n] {
					notify(n)
				}
			}
		}
		previousHeads = heads
		prev = cur
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
