package storetest

import (
	"fmt"
	"sync"

	"github.com/mashiro/urdr/store"
)

var uniquesTests = map[string]func(*env){
	// Claiming values inside Append records ownership per namespace and
	// LookupUnique resolves the owning stream.
	"ClaimAndLookupUnique": func(e *env) {
		if _, ok, err := e.s.LookupUnique(e.ctx, "email", "alice@example.com"); err != nil || ok {
			e.Fatalf("LookupUnique before claim = %v, %v; want false", ok, err)
		}
		a := events("alice", 0, 1)
		a.Uniques = []store.UniqueOp{
			{Namespace: "email", Stream: ref("alice"), Claim: []string{"alice@example.com", "a@example.com"}},
			{Namespace: "handle", Stream: ref("alice"), Claim: []string{"alice@example.com"}},
		}
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatalf("Append with Uniques: %v", err)
		}
		for _, tc := range []struct {
			ns, val string
		}{
			{"email", "alice@example.com"},
			{"email", "a@example.com"},
			{"handle", "alice@example.com"},
		} {
			owner, ok, err := e.s.LookupUnique(e.ctx, tc.ns, tc.val)
			if err != nil || !ok || owner != ref("alice") {
				e.Errorf("LookupUnique(%q, %q) = %v, %v, %v; want account-alice", tc.ns, tc.val, owner, ok, err)
			}
		}
		// Another stream can claim the same value in a different namespace.
		b := events("bob", 0, 1)
		b.Uniques = []store.UniqueOp{{Namespace: "nickname", Stream: ref("bob"), Claim: []string{"alice@example.com"}}}
		if _, err := e.s.Append(e.ctx, b, nil); err != nil {
			e.Fatalf("Append claiming same value in other namespace: %v", err)
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "nickname", "alice@example.com"); err != nil || !ok || owner != ref("bob") {
			e.Errorf("LookupUnique(nickname) = %v, %v, %v; want account-bob", owner, ok, err)
		}
	},

	// Claiming a value owned by another stream fails with IsUniqueViolation
	// and rolls back the Append atomically; concurrent claims have one winner.
	"UniqueViolationRollsBackAppend": func(e *env) {
		a := events("alice", 0, 1)
		a.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref("alice"), Claim: []string{"taken@example.com"}}}
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatal(err)
		}
		b := events("bob", 0, 1)
		b.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref("bob"), Claim: []string{"bob@example.com", "taken@example.com"}}}
		_, err := e.s.Append(e.ctx, b, e.seeRecords("bob"))
		if err == nil || !e.s.IsUniqueViolation(err) {
			e.Fatalf("Append claiming taken value = %v, want IsUniqueViolation", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("bob"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("bob has %d events after unique violation, want 0", len(got))
		}
		if _, ok, err := e.s.LookupUnique(e.ctx, "email", "bob@example.com"); err != nil || ok {
			e.Errorf("bob@example.com remained claimed after rollback: %v, %v", ok, err)
		}
		if len(e.seen("bob")) != 0 {
			e.Errorf("inline ran or committed on unique violation")
		}

		// Concurrent claims on the same unique value across processes: exactly
		// one succeeds and the rest fail with IsUniqueViolation.
		const racers = 6
		stores := []store.Store{e.s, e.h.Open()}
		errs := make([]error, racers)
		var wg sync.WaitGroup
		for i := range racers {
			wg.Go(func() {
				id := fmt.Sprintf("racer-%d", i)
				ap := events(id, 0, 1)
				ap.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref(id), Claim: []string{"race@example.com"}}}
				_, errs[i] = stores[i%len(stores)].Append(e.ctx, ap, nil)
			})
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case !e.s.IsUniqueViolation(err):
				e.Errorf("losing unique claim = %v, want IsUniqueViolation", err)
			}
		}
		if won != 1 {
			e.Fatalf("%d of %d concurrent unique claims won, want 1", won, racers)
		}
	},

	// Release frees values owned by the stream (never another stream's),
	// ReleaseAll frees all values in the namespace for that stream, and
	// released values can be claimed again.
	"ReleaseAndReclaimUnique": func(e *env) {
		a := events("alice", 0, 1)
		a.Uniques = []store.UniqueOp{
			{Namespace: "email", Stream: ref("alice"), Claim: []string{"a1@example.com", "a2@example.com"}},
			{Namespace: "phone", Stream: ref("alice"), Claim: []string{"+15550001"}},
		}
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatal(err)
		}
		// Another stream attempting to release alice's value does not release it.
		steal := events("bob", 0, 1)
		steal.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref("bob"), Release: []string{"a1@example.com"}}}
		if _, err := e.s.Append(e.ctx, steal, nil); err != nil {
			e.Fatal(err)
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "email", "a1@example.com"); err != nil || !ok || owner != ref("alice") {
			e.Fatalf("another stream's Release affected alice's claim: %v, %v, %v", owner, ok, err)
		}

		// Alice releases a1 and claims a3 atomically.
		swap := events("alice", 1, 1)
		swap.Uniques = []store.UniqueOp{{
			Namespace: "email",
			Stream:    ref("alice"),
			Release:   []string{"a1@example.com"},
			Claim:     []string{"a3@example.com"},
		}}
		if _, err := e.s.Append(e.ctx, swap, nil); err != nil {
			e.Fatalf("Release+Claim: %v", err)
		}
		if _, ok, err := e.s.LookupUnique(e.ctx, "email", "a1@example.com"); err != nil || ok {
			e.Errorf("a1 still claimed after Release")
		}
		// Bob can now claim a1.
		reclaim := events("bob", 1, 1)
		reclaim.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref("bob"), Claim: []string{"a1@example.com"}}}
		if _, err := e.s.Append(e.ctx, reclaim, nil); err != nil {
			e.Fatalf("bob reclaiming released value: %v", err)
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "email", "a1@example.com"); err != nil || !ok || owner != ref("bob") {
			e.Errorf("LookupUnique(a1) = %v, %v, %v; want account-bob", owner, ok, err)
		}

		// ReleaseAll on email for alice releases a2 and a3, swaps to a4, and
		// leaves alice's phone and bob's email untouched.
		relAll := events("alice", 2, 1)
		relAll.Uniques = []store.UniqueOp{{
			Namespace:  "email",
			Stream:     ref("alice"),
			ReleaseAll: true,
			Claim:      []string{"a4@example.com"},
		}}
		if _, err := e.s.Append(e.ctx, relAll, nil); err != nil {
			e.Fatalf("ReleaseAll+Claim: %v", err)
		}
		for _, gone := range []string{"a2@example.com", "a3@example.com"} {
			if _, ok, err := e.s.LookupUnique(e.ctx, "email", gone); err != nil || ok {
				e.Errorf("%s still claimed after ReleaseAll", gone)
			}
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "email", "a4@example.com"); err != nil || !ok || owner != ref("alice") {
			e.Errorf("a4 = %v, %v, %v; want account-alice", owner, ok, err)
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "phone", "+15550001"); err != nil || !ok || owner != ref("alice") {
			e.Errorf("phone = %v, %v, %v; want untouched account-alice", owner, ok, err)
		}
		if owner, ok, err := e.s.LookupUnique(e.ctx, "email", "a1@example.com"); err != nil || !ok || owner != ref("bob") {
			e.Errorf("bob's email = %v, %v, %v; want untouched account-bob", owner, ok, err)
		}
	},

	// Deleting a stream frees all of its unique claims across namespaces.
	"DeleteReleasesUniqueClaims": func(e *env) {
		a := events("alice", 0, 1)
		a.Uniques = []store.UniqueOp{
			{Namespace: "email", Stream: ref("alice"), Claim: []string{"alice@example.com"}},
			{Namespace: "phone", Stream: ref("alice"), Claim: []string{"+15550002"}},
		}
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Delete(e.ctx, ref("alice"), nil); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		if _, ok, err := e.s.LookupUnique(e.ctx, "email", "alice@example.com"); err != nil || ok {
			e.Errorf("email still claimed after Delete")
		}
		if _, ok, err := e.s.LookupUnique(e.ctx, "phone", "+15550002"); err != nil || ok {
			e.Errorf("phone still claimed after Delete")
		}
		// Another stream can claim the freed value.
		b := events("bob", 0, 1)
		b.Uniques = []store.UniqueOp{{Namespace: "email", Stream: ref("bob"), Claim: []string{"alice@example.com"}}}
		if _, err := e.s.Append(e.ctx, b, nil); err != nil {
			e.Fatalf("re-claiming after Delete: %v", err)
		}
	},
}
