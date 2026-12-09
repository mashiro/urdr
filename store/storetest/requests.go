package storetest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

func (e *env) request(r store.Request) uint64 {
	e.Helper()
	id, err := e.s.Request(e.ctx, r)
	if err != nil {
		e.Fatalf("Request: %v", err)
	}
	return id
}

func ids(rs []store.Request) []uint64 {
	out := make([]uint64, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}

var requestTests = map[string]func(*env){
	// A request is claimed by one process, extended, finished, and purged cleanly.
	"ARequestIsClaimedOnce": func(e *env) {
		other := e.h.Open()
		retryKey := store.EventKey{Shard: 2, Seq: 7}
		a := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		b := e.request(store.Request{Kind: store.RequestRetry, Name: "p", Key: retryKey, Actor: "ops"})
		e.request(store.Request{Kind: store.RequestRebuild, Name: "q"})

		if pending := e.requests(store.RequestFilter{ID: a}); len(pending) != 1 || pending[0].State != store.RequestPending ||
			pending[0].Kind != store.RequestRebuild || pending[0].Name != "p" || pending[0].RequestedAt.IsZero() || !pending[0].FinishedAt.IsZero() {
			e.Fatalf("pending request = %+v", pending)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"other"}, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming for other = %+v, %v", claimed, err)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, nil, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming for nil = %+v, %v", claimed, err)
		}
		claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 10)
		if err != nil {
			e.Fatal(err)
		}
		if len(claimed) != 2 || claimed[0].ID != a || claimed[1].ID != b || claimed[1].Kind != store.RequestRetry || claimed[1].Key != retryKey ||
			claimed[1].Actor != "ops" || claimed[0].State != store.RequestRunning {
			e.Fatalf("claimed = %+v, want [a, b] running", claimed)
		}
		if again, err := other.ClaimRequests(e.ctx, []string{"p"}, 10); err != nil || len(again) != 0 {
			e.Errorf("claiming again = %+v, %v; want empty", again, err)
		}
		if err := e.s.CancelRequest(e.ctx, a); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling running request = %v, want ErrNotPending", err)
		}
		if err := e.s.ExtendRequest(e.ctx, a); err != nil {
			e.Fatal(err)
		}
		if err := e.s.FinishRequest(e.ctx, a, ""); err != nil {
			e.Fatal(err)
		}
		if err := e.s.FinishRequest(e.ctx, b, "down"); err != nil {
			e.Fatal(err)
		}
		if err := e.s.CancelRequest(e.ctx, a); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling finished request = %v, want ErrNotPending", err)
		}
		rs := e.requests(store.RequestFilter{Name: "p"})
		if len(rs) != 2 || rs[0].State != store.RequestFailed || rs[0].Error != "down" || rs[1].State != store.RequestSucceeded || rs[1].FinishedAt.IsZero() {
			e.Errorf("Requests(p) = %+v; want failed then succeeded", rs)
		}
		if open := e.requests(store.RequestFilter{Open: true}); len(open) != 1 || open[0].Name != "q" {
			e.Errorf("Open requests = %+v, want [q]", open)
		}
		// Purging keeps pending requests and removes finished ones.
		if err := e.s.PurgeRequests(e.ctx, 0); err != nil {
			e.Fatal(err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 1 || rs[0].Name != "q" || rs[0].State != store.RequestPending {
			e.Errorf("Requests after PurgeRequests(0) = %+v; want only q pending", rs)
		}
	},

	// Concurrent ClaimRequests hands each request to exactly one process.
	"ConcurrentClaimsHandEachRequestOut": func(e *env) {
		const requests = 20
		for range requests {
			e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		}
		var mu sync.Mutex
		got := map[uint64]int{}
		var wg sync.WaitGroup
		for range 4 {
			s := e.h.Open()
			wg.Go(func() {
				for range requests {
					claimed, err := s.ClaimRequests(e.ctx, []string{"p", "q"}, 2)
					if err != nil {
						e.Errorf("ClaimRequests: %v", err)
						return
					}
					mu.Lock()
					for _, r := range claimed {
						got[r.ID]++
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		for id, n := range got {
			if n != 1 {
				e.Errorf("request %d claimed %d times", id, n)
			}
		}
		if len(got) != requests {
			e.Errorf("%d requests claimed, want %d", len(got), requests)
		}
	},

	// ClaimRequests does not miss a pending request while others poll and purge.
	"AClaimIsNotMissedWhileOthersLook": func(e *env) {
		ctx, stop := context.WithCancel(e.ctx)
		var wg sync.WaitGroup
		defer wg.Wait()
		defer stop()
		for range 2 {
			s := e.h.Open()
			wg.Go(func() {
				for ctx.Err() == nil {
					if _, err := s.ClaimRequests(ctx, []string{"q"}, 1); err != nil && ctx.Err() == nil {
						e.Errorf("ClaimRequests(q): %v", err)
						return
					}
					time.Sleep(2 * time.Millisecond)
				}
			})
			wg.Go(func() {
				for ctx.Err() == nil {
					if err := s.PurgeRequests(ctx, time.Hour); err != nil && ctx.Err() == nil {
						e.Errorf("PurgeRequests: %v", err)
						return
					}
					time.Sleep(2 * time.Millisecond)
				}
			})
		}
		for range 25 {
			id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
			claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1)
			if err != nil {
				e.Fatalf("ClaimRequests: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ID != id {
				e.Fatalf("claimed = %+v, want request %d", claimed, id)
			}
			if err := e.s.FinishRequest(e.ctx, id, ""); err != nil {
				e.Fatalf("FinishRequest: %v", err)
			}
		}
	},

	// A pending request can be canceled and is then unclaimable.
	"APendingRequestIsCanceled": func(e *env) {
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p", Actor: "ops"})
		if err := e.s.CancelRequest(e.ctx, id); err != nil {
			e.Fatalf("CancelRequest: %v", err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestCanceled || rs[0].FinishedAt.IsZero() {
			e.Errorf("request = %+v, want canceled", rs)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming canceled request = %+v, %v", claimed, err)
		}
		if err := e.s.CancelRequest(e.ctx, id); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling again = %v, want ErrNotPending", err)
		}
		if err := e.s.CancelRequest(e.ctx, id+1000); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling nonexistent = %v, want ErrNotPending", err)
		}
	},

	// Requests lists newest first, by name and cursor page.
	"RequestsListsByNameAndPage": func(e *env) {
		var made []uint64
		for i := range 5 {
			name := "p"
			if i%2 == 1 {
				name = "q"
			}
			made = append(made, e.request(store.Request{Kind: store.RequestRebuild, Name: name}))
		}
		for i := 1; i < len(made); i++ {
			if made[i] <= made[i-1] {
				e.Fatalf("request ids %v do not strictly increase", made)
			}
		}
		check := func(f store.RequestFilter, want ...uint64) {
			e.Helper()
			if got := ids(e.requests(f)); !slices.Equal(got, want) {
				e.Errorf("Requests(%+v) = %v, want %v", f, got, want)
			}
		}
		check(store.RequestFilter{}, made[4], made[3], made[2], made[1], made[0])
		check(store.RequestFilter{Name: "q"}, made[3], made[1])
		check(store.RequestFilter{Limit: 2}, made[4], made[3])
		check(store.RequestFilter{Before: made[3], Limit: 2}, made[2], made[1])
		check(store.RequestFilter{Name: "p", Before: made[4]}, made[2], made[0])
		check(store.RequestFilter{ID: made[2]}, made[2])
		check(store.RequestFilter{ID: made[4] + 1000})
	},

	// A request whose claims run out RequestClaims times expires.
	"ARequestWhoseProcessesStopExpires": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("Harness.Lapse not configured")
		}
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		for i := range store.RequestClaims {
			claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1)
			if err != nil || len(claimed) != 1 || claimed[0].ID != id {
				e.Fatalf("claim %d = %+v, %v", i+1, claimed, err)
			}
			e.h.Lapse()
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(claimed) != 0 {
			e.Errorf("claiming after max claims = %+v, %v; want empty", claimed, err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestExpired {
			e.Errorf("request = %+v; want expired", rs)
		}
		if rs := e.requests(store.RequestFilter{Open: true}); len(rs) != 0 {
			e.Errorf("open requests = %+v; want none", rs)
		}
		if err := e.s.CancelRequest(e.ctx, id); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("CancelRequest(expired) = %v, want ErrNotPending", err)
		}
	},

	// A request whose claim lapsed returns to pending and can be claimed or canceled.
	"ARequestWhoseClaimRanOutIsClaimedAgain": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("Harness.Lapse not configured")
		}
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(claimed) != 1 {
			e.Fatalf("claim = %+v, %v", claimed, err)
		}
		e.h.Lapse()
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestPending {
			e.Errorf("request after Lapse = %+v; want pending", rs)
		}
		again, err := e.h.Open().ClaimRequests(e.ctx, []string{"p"}, 1)
		if err != nil || len(again) != 1 || again[0].ID != id {
			e.Fatalf("re-claim = %+v, %v; want request %d", again, err, id)
		}
		if again, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(again) != 0 {
			e.Errorf("claiming while held = %+v, %v; want empty", again, err)
		}
		e.h.Lapse()
		if err := e.s.CancelRequest(e.ctx, id); err != nil {
			e.Fatalf("CancelRequest after Lapse: %v", err)
		}
		if err := e.s.FinishRequest(e.ctx, id, ""); err != nil {
			e.Fatalf("FinishRequest: %v", err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestSucceeded {
			e.Errorf("request after FinishRequest = %+v; want succeeded", rs)
		}
	},
}
