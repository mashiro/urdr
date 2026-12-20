//go:build fdb

package foundationdb

import (
	"context"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

type request struct {
	store.Request
	Claim    time.Time
	Attempts int
}

func (t *transaction) enqueue(r store.Request) uint64 {
	k := t.key("request-id")
	r.ID = t.number(k) + 1
	t.put(k, r.ID)
	r.RequestedAt = time.Now().UTC()
	if r.State == store.RequestSucceeded {
		r.FinishedAt = r.RequestedAt
	}
	t.put(t.key("request", r.ID), request{Request: r})
	return r.ID
}

func (t *transaction) instant(kind store.RequestKind, name string, key store.EventKey, actor string) {
	t.enqueue(store.Request{Kind: kind, Name: name, Key: key, Actor: actor, State: store.RequestSucceeded})
}

func (s *localStore) Request(ctx context.Context, r store.Request) (id uint64, err error) {
	err = s.run(ctx, func(t *transaction) error {
		r.State = store.RequestPending
		id = t.enqueue(r)
		t.signal(coord.NoticeRequested)
		return nil
	})
	return
}

func (r *request) expire(now time.Time) {
	if r.State == store.RequestRunning && !r.Claim.After(now) {
		r.State = store.RequestPending
	}
	if r.State == store.RequestPending && (r.Attempts >= store.RequestClaims || now.Sub(r.RequestedAt) >= store.RequestExpiry) {
		r.State = store.RequestExpired
		r.FinishedAt = now
	}
}

func (s *localStore) ClaimRequests(ctx context.Context, names []string, n int) (out []store.Request, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		now := time.Now().UTC()
		for _, r := range list[request](t, t.key("request")) {
			if !slices.Contains(names, r.Name) {
				continue
			}
			before := r.State
			r.expire(now)
			if r.State == store.RequestPending && len(out) < n {
				r.State = store.RequestRunning
				r.Claim = now.Add(store.RequestClaim)
				r.Attempts++
				out = append(out, r.Request)
			} else if before == r.State {
				continue
			}
			t.put(t.key("request", r.ID), r)
		}
		return nil
	})
	return
}

func (s *localStore) updateRequest(ctx context.Context, id uint64, fn func(*request) error) error {
	return s.run(ctx, func(t *transaction) error {
		k := t.key("request", id)
		var r request
		if !t.get(k, &r) {
			return store.ErrNotPending
		}
		if err := fn(&r); err != nil {
			return err
		}
		t.put(k, r)
		return nil
	})
}

func (s *localStore) ExtendRequest(ctx context.Context, id uint64) error {
	return s.updateRequest(ctx, id, func(r *request) error {
		if r.State == store.RequestRunning {
			r.Claim = time.Now().UTC().Add(store.RequestClaim)
		}
		return nil
	})
}

func (s *localStore) FinishRequest(ctx context.Context, id uint64, failure string) error {
	return s.updateRequest(ctx, id, func(r *request) error {
		// A worker may finish after its claim expired and an operator canceled it.
		r.State = store.RequestSucceeded
		if failure != "" {
			r.State = store.RequestFailed
		}
		r.Error = failure
		r.FinishedAt = time.Now().UTC()
		r.Claim = time.Time{}
		return nil
	})
}

func (s *localStore) CancelRequest(ctx context.Context, id uint64) error {
	return s.updateRequest(ctx, id, func(r *request) error {
		r.expire(time.Now().UTC())
		if r.State != store.RequestPending {
			return store.ErrNotPending
		}
		r.State = store.RequestCanceled
		r.FinishedAt = time.Now().UTC()
		return nil
	})
}

func (s *localStore) Requests(ctx context.Context, f store.RequestFilter) (out []store.Request, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		all := list[request](t, t.key("request"))
		for _, r := range slices.Backward(all) {
			r.expire(time.Now().UTC())
			if f.ID != 0 && r.ID != f.ID || f.Name != "" && r.Name != f.Name || f.Before > 0 && r.ID >= f.Before || f.Open && r.State > store.RequestRunning {
				continue
			}
			out = append(out, r.Request)
			if len(out) == f.Limit {
				break
			}
		}
		return nil
	})
	return
}

func (s *localStore) PurgeRequests(ctx context.Context, age time.Duration) error {
	return s.run(ctx, func(t *transaction) error {
		for _, r := range list[request](t, t.key("request")) {
			r.expire(time.Now().UTC())
			if !r.FinishedAt.IsZero() && time.Since(r.FinishedAt) >= age {
				t.clear(t.key("request", r.ID))
			}
		}
		return nil
	})
}

func (s *localStore) Register(ctx context.Context, entries []store.RegistryEntry) error {
	return s.run(ctx, func(t *transaction) error {
		for _, e := range entries {
			k := t.key("registry", string(e.Kind), e.Name, e.Digest)
			var old store.RegistryEntry
			e.LastSeenAt = time.Now().UTC()
			e.FirstSeenAt = e.LastSeenAt
			if t.get(k, &old) {
				e.FirstSeenAt = old.FirstSeenAt
			}
			t.put(k, e)
		}
		return nil
	})
}

func (s *localStore) Registry(ctx context.Context) (out []store.RegistryEntry, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = list[store.RegistryEntry](t, t.key("registry"))
		for i := range out {
			out[i].Data = nil
		}
		return nil
	})
	return
}

func (s *localStore) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	return s.run(ctx, func(t *transaction) error {
		for i, e := range entries {
			var row store.RegistryEntry
			t.get(t.key("registry", string(e.Kind), e.Name, e.Digest), &row)
			entries[i].Data = row.Data
		}
		return nil
	})
}

func (s *localStore) Activity(ctx context.Context, since time.Time, bucket time.Duration, n int) (out store.Activity, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = store.Activity{}
		counts := map[store.ActivityCount]int{}
		left := n
		for sh, h := range t.heads() {
			out.TotalEvents += h
			for _, r := range t.records(t.key("log", sh), store.Range{Newest: true, Limit: left + 1}) {
				if r.StoredAt.Before(since) {
					continue
				}
				if left == 0 {
					out.Partial = true
					break
				}
				left--
				counts[store.ActivityCount{Bucket: int(r.StoredAt.Sub(since) / bucket), StreamType: r.Stream.Type, Event: r.Case}]++
			}
		}
		for k, v := range counts {
			k.Count = v
			out.Counts = append(out.Counts, k)
		}
		return nil
	})
	return
}
