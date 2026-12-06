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
	// A request is claimed by one process, which records how it ended.
	"ARequestIsClaimedOnce": func(e *env) {
		other := e.h.Open()
		a := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		b := e.request(store.Request{Kind: store.RequestRetry, Name: "p", Position: 7, Actor: "ops"})
		e.request(store.Request{Kind: store.RequestRebuild, Name: "q"})
		if pending := e.requests(store.RequestFilter{ID: a}); len(pending) != 1 || pending[0].State != store.RequestPending ||
			pending[0].Kind != store.RequestRebuild || pending[0].Name != "p" || pending[0].RequestedAt.IsZero() || !pending[0].FinishedAt.IsZero() {
			e.Fatalf("the request = %+v, want it pending", pending)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"other"}, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming for another name = %+v, %v; want nothing", claimed, err)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, nil, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming for no name = %+v, %v; want nothing", claimed, err)
		}
		claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 10)
		if err != nil {
			e.Fatal(err)
		}
		if len(claimed) != 2 || claimed[0].ID != a || claimed[1].ID != b || claimed[1].Kind != store.RequestRetry || claimed[1].Position != 7 ||
			claimed[1].Actor != "ops" || claimed[0].State != store.RequestRunning {
			e.Fatalf("claimed = %+v, want p's requests, oldest first, running", claimed)
		}
		if again, err := other.ClaimRequests(e.ctx, []string{"p"}, 10); err != nil || len(again) != 0 {
			e.Errorf("claiming again = %+v, %v; want nothing", again, err)
		}
		if err := e.s.CancelRequest(e.ctx, a); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling a running request = %v, want ErrNotPending", err)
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
			e.Errorf("canceling a finished request = %v, want ErrNotPending", err)
		}
		rs := e.requests(store.RequestFilter{Name: "p"})
		if len(rs) != 2 || rs[0].State != store.RequestFailed || rs[0].Error != "down" || rs[1].State != store.RequestSucceeded || rs[1].FinishedAt.IsZero() {
			e.Errorf("requests = %+v, want the retry failed and the rebuild succeeded, newest first", rs)
		}
		if open := e.requests(store.RequestFilter{Open: true}); len(open) != 1 || open[0].Name != "q" {
			e.Errorf("open requests = %+v, want q's", open)
		}

		// Purging keeps what has not finished.
		if err := e.s.PurgeRequests(e.ctx, 0); err != nil {
			e.Fatal(err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 1 || rs[0].Name != "q" || rs[0].State != store.RequestPending {
			e.Errorf("requests after purging = %+v; want q's, pending", rs)
		}
	},

	// Of the processes claiming at once, one gets each request.
	"ConcurrentClaimsHandEachRequestOut": func(e *env) {
		const requests = 24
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
				e.Errorf("request %d was claimed %d times", id, n)
			}
		}
		if len(got) != requests {
			e.Errorf("%d requests were claimed, want %d", len(got), requests)
		}
	},

	// A claim gets the pending request whatever other processes do with
	// the requests meanwhile: claiming for other names and purging look
	// at its row (and, in a database that locks the rows a statement
	// looks at, lock it for a moment) without taking it. The others pause
	// between their looks, so as not to keep the tests beside this one
	// from the processors.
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
						e.Errorf("ClaimRequests for another name: %v", err)
						return
					}
					time.Sleep(time.Millisecond)
				}
			})
			wg.Go(func() {
				for ctx.Err() == nil {
					if err := s.PurgeRequests(ctx, time.Hour); err != nil && ctx.Err() == nil {
						e.Errorf("PurgeRequests: %v", err)
						return
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
		for range 100 {
			id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
			claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1)
			if err != nil {
				e.Fatalf("ClaimRequests: %v", err)
			}
			if len(claimed) != 1 || claimed[0].ID != id {
				e.Fatalf("claimed = %+v, want request %d, which is pending", claimed, id)
			}
			if err := e.s.FinishRequest(e.ctx, id, ""); err != nil {
				e.Fatalf("FinishRequest: %v", err)
			}
		}
	},

	// A pending request can be canceled, and is then no process's.
	"APendingRequestIsCanceled": func(e *env) {
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p", Actor: "ops"})
		if err := e.s.CancelRequest(e.ctx, id); err != nil {
			e.Fatalf("CancelRequest: %v", err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestCanceled || rs[0].FinishedAt.IsZero() {
			e.Errorf("the request = %+v, want it canceled", rs)
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 10); err != nil || len(claimed) != 0 {
			e.Errorf("claiming a canceled request = %+v, %v", claimed, err)
		}
		if err := e.s.CancelRequest(e.ctx, id); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling again = %v, want ErrNotPending", err)
		}
		if err := e.s.CancelRequest(e.ctx, id+1000); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("canceling a request that was never made = %v, want ErrNotPending", err)
		}
	},

	// Requests lists the requests newest first, by name and by page.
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
				e.Fatalf("the requests' ids %v do not grow", made)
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

	// A request whose processes stop again and again, their claims
	// running out, expires rather than being run forever.
	"ARequestWhoseProcessesStopExpires": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("the adapter's tests cannot make claims run out (Harness.Lapse)")
		}
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		for i := range store.RequestClaims {
			claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1)
			if err != nil || len(claimed) != 1 || claimed[0].ID != id {
				e.Fatalf("claim %d = %+v, %v; want the request", i+1, claimed, err)
			}
			// As if the process running it stopped: its claim runs out.
			e.h.Lapse()
		}
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(claimed) != 0 {
			e.Errorf("claiming once more = %+v, %v; want nothing", claimed, err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestExpired {
			e.Errorf("request = %+v; want it expired", rs)
		}
		if rs := e.requests(store.RequestFilter{Open: true}); len(rs) != 0 {
			e.Errorf("open requests = %+v; want none", rs)
		}
		if err := e.s.CancelRequest(e.ctx, id); !errors.Is(err, store.ErrNotPending) {
			e.Errorf("CancelRequest = %v, want ErrNotPending", err)
		}
	},

	// A request whose claim ran out is another process's to claim, and
	// the process that still ran it records how it ended all the same.
	"ARequestWhoseClaimRanOutIsClaimedAgain": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("the adapter's tests cannot make claims run out (Harness.Lapse)")
		}
		id := e.request(store.Request{Kind: store.RequestRebuild, Name: "p"})
		if claimed, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(claimed) != 1 {
			e.Fatalf("claim = %+v, %v", claimed, err)
		}
		e.h.Lapse()
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestPending {
			e.Errorf("the request whose claim ran out = %+v, want it pending", rs)
		}
		// Another process claims it, and then stops as well.
		again, err := e.h.Open().ClaimRequests(e.ctx, []string{"p"}, 1)
		if err != nil || len(again) != 1 || again[0].ID != id {
			e.Fatalf("claiming the request whose claim ran out = %+v, %v; want the request", again, err)
		}
		if again, err := e.s.ClaimRequests(e.ctx, []string{"p"}, 1); err != nil || len(again) != 0 {
			e.Errorf("claiming the request while it is claimed = %+v, %v; want nothing", again, err)
		}
		e.h.Lapse()
		if err := e.s.CancelRequest(e.ctx, id); err != nil {
			e.Fatalf("CancelRequest of a request whose claim ran out: %v", err)
		}
		// The process that claimed it was still running it.
		if err := e.s.FinishRequest(e.ctx, id, ""); err != nil {
			e.Fatalf("FinishRequest: %v", err)
		}
		if rs := e.requests(store.RequestFilter{ID: id}); len(rs) != 1 || rs[0].State != store.RequestSucceeded {
			e.Errorf("the request = %+v, want how it ended recorded over the cancel", rs)
		}
	},
}
