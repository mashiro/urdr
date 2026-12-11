package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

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
		_, err := e.s.Append(e.ctx, b, seeRecords("bob"))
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

var viewsTests = map[string]func(*env){
	// EnsureViews creates the tables of several views and returns the active
	// version of each: the version given for a new view, and the one that
	// was active for a view that had one.
	"SeveralViewsAreEnsuredTogether": func(e *env) {
		if got, err := e.s.EnsureViews(e.ctx, nil); err != nil || len(got) != 0 {
			e.Fatalf("EnsureViews of none = %v, %v", got, err)
		}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{{Name: "carts", Version: 1}}); err != nil {
			e.Fatal(err)
		}
		specs := []store.ViewSpec{
			{Name: "carts", Version: 2, Indexes: []store.ViewIndex{{Name: "owner", Kind: store.IndexString}}},
			{Name: "orders", Version: 3},
		}
		for range 2 {
			got, err := e.s.EnsureViews(e.ctx, specs)
			if err != nil || len(got) != 2 || got["carts"] != 1 || got["orders"] != 3 {
				e.Fatalf("EnsureViews = %v, %v; want carts at 1 and orders at 3", got, err)
			}
		}
		// The tables are there: a row of each version is written and read.
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{
				{View: "carts", Version: 2, Indexes: specs[0].Indexes, Upserts: []store.ViewRow{{Key: "c1", Data: []byte("cart"), Indexes: map[string]any{"owner": "a"}}}},
				{View: "orders", Version: 3, Upserts: []store.ViewRow{{Key: "o1", Data: []byte("order")}}},
			})
		})
		// Views that exist are ensured beside a transaction that has written
		// one and not committed: a process starts while commands run.
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			if err := e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{
				{View: "orders", Version: 3, Upserts: []store.ViewRow{{Key: "o2", Data: []byte("order")}}},
			}); err != nil {
				return err
			}
			soon, cancel := context.WithTimeout(e.ctx, 10*time.Second)
			defer cancel()
			if got, err := e.s.EnsureViews(soon, specs); err != nil || got["orders"] != 3 {
				e.Errorf("EnsureViews beside a writer of a view = %v, %v", got, err)
			}
			return nil
		})
		if data, ok, err := e.s.GetView(e.ctx, "carts", 2, "c1"); err != nil || !ok || string(data) != "cart" {
			e.Errorf("carts v2 row = %q, %v, %v", data, ok, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "orders", 3, "o1"); err != nil || !ok || string(data) != "order" {
			e.Errorf("orders v3 row = %q, %v, %v", data, ok, err)
		}
	},

	// EnsureViews creates versioned tables idempotently, initializes the active
	// version once, and ActivateView switches the active version for blue-green
	// queries.
	"EnsureAndActiveViewVersion": func(e *env) {
		if v, ok, err := e.s.ActiveViewVersion(e.ctx, "orders"); err != nil || ok || v != 0 {
			e.Fatalf("ActiveViewVersion before EnsureViews = %d, %v, %v; want 0, false", v, ok, err)
		}
		spec1 := store.ViewSpec{Name: "orders", Version: 1}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec1}); err != nil {
			e.Fatalf("EnsureViews v1: %v", err)
		}
		// Idempotent repeat.
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec1}); err != nil {
			e.Fatalf("EnsureViews v1 again: %v", err)
		}
		if v, ok, err := e.s.ActiveViewVersion(e.ctx, "orders"); err != nil || !ok || v != 1 {
			e.Fatalf("ActiveViewVersion = %d, %v, %v; want 1, true", v, ok, err)
		}

		// Ensure v2 does not flip active version away from v1.
		spec2 := store.ViewSpec{Name: "orders", Version: 2}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec2}); err != nil {
			e.Fatalf("EnsureViews v2: %v", err)
		}
		if v, ok, err := e.s.ActiveViewVersion(e.ctx, "orders"); err != nil || !ok || v != 1 {
			e.Fatalf("ActiveViewVersion after EnsureViews v2 = %d, %v, %v; want 1, true", v, ok, err)
		}

		// Write distinct data to v1 and v2.
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{
				{View: "orders", Version: 1, Upserts: []store.ViewRow{{Key: "o1", Data: []byte("v1-data")}}},
				{View: "orders", Version: 2, Upserts: []store.ViewRow{{Key: "o1", Data: []byte("v2-data")}}},
			})
		})
		if data, ok, err := e.s.GetView(e.ctx, "orders", 0, "o1"); err != nil || !ok || string(data) != "v1-data" {
			e.Errorf("GetView(active) = %q, %v, %v; want v1-data", data, ok, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "orders", 2, "o1"); err != nil || !ok || string(data) != "v2-data" {
			e.Errorf("GetView(v2) = %q, %v, %v; want v2-data", data, ok, err)
		}
		if _, ok, err := e.s.GetView(e.ctx, "orders", 0, "missing"); err != nil || ok {
			e.Errorf("GetView(missing) = %v, %v; want false", ok, err)
		}

		for _, version := range []int64{0, 2} {
			got, err := e.s.GetViews(e.ctx, "orders", version, []string{"o1", "missing", "o1"})
			want := "v1-data"
			if version == 2 {
				want = "v2-data"
			}
			if err != nil || len(got) != 1 || string(got["o1"]) != want {
				e.Fatalf("GetViews v%d: %v %v", version, got, err)
			}
		}
		if got, err := e.s.GetViews(e.ctx, "not_registered", 0, nil); err != nil || len(got) != 0 {
			e.Fatalf("empty GetViews: %v %v", got, err)
		}
		// Flip active version to 2; active queries now read v2 while explicit v1
		// still reads v1.
		if err := e.s.ActivateView(e.ctx, "orders", 2); err != nil {
			e.Fatalf("ActivateView(2): %v", err)
		}
		if v, ok, err := e.s.ActiveViewVersion(e.ctx, "orders"); err != nil || !ok || v != 2 {
			e.Fatalf("ActiveViewVersion = %d, %v, %v; want 2, true", v, ok, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "orders", 0, "o1"); err != nil || !ok || string(data) != "v2-data" {
			e.Errorf("GetView(active after flip) = %q, %v, %v; want v2-data", data, ok, err)
		}

		if got, err := e.s.GetViews(e.ctx, "orders", 0, []string{"o1"}); err != nil || string(got["o1"]) != "v2-data" {
			e.Fatalf("GetViews after flip: %v %v", got, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "orders", 1, "o1"); err != nil || !ok || string(data) != "v1-data" {
			e.Errorf("GetView(explicit v1 after flip) = %q, %v, %v; want v1-data", data, ok, err)
		}
	},

	// Append.Views upserts and deletes view rows atomically with the appended
	// events, rolling back if Append fails.
	"AppendMutatesViewsAtomically": func(e *env) {
		spec := store.ViewSpec{
			Name:    "balances",
			Version: 1,
			Indexes: []store.ViewIndex{{Name: "cents", Kind: store.IndexInt64}},
		}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec}); err != nil {
			e.Fatal(err)
		}

		// Successful append writes view rows.
		a := events("1", 0, 1)
		a.Views = []store.ViewMutation{{
			View:    "balances",
			Version: 1,
			Indexes: spec.Indexes,
			Upserts: []store.ViewRow{
				{Key: "1", Data: []byte("100"), Indexes: map[string]any{"cents": int64(100)}},
				{Key: "tmp", Data: []byte("temp"), Indexes: map[string]any{"cents": int64(1)}},
			},
		}}
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatalf("Append with views: %v", err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "balances", 0, "1"); err != nil || !ok || string(data) != "100" {
			e.Fatalf("GetView(1) = %q, %v, %v; want 100", data, ok, err)
		}

		// Failing append (inline error) rolls back view upserts and deletes.
		unlucky := errors.New("unlucky")
		bad := events("1", 1, 1)
		bad.Views = []store.ViewMutation{{
			View:    "balances",
			Version: 1,
			Indexes: spec.Indexes,
			Upserts: []store.ViewRow{{Key: "1", Data: []byte("999"), Indexes: map[string]any{"cents": int64(999)}}},
			Deletes: []string{"tmp"},
		}}
		if _, err := e.s.Append(e.ctx, bad, func(context.Context, store.Tx, []store.Record) error { return unlucky }); !errors.Is(err, unlucky) {
			e.Fatalf("Append = %v, want unlucky", err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "balances", 0, "1"); err != nil || !ok || string(data) != "100" {
			e.Errorf("GetView(1) after rollback = %q, %v, %v; want 100", data, ok, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "balances", 0, "tmp"); err != nil || !ok || string(data) != "temp" {
			e.Errorf("GetView(tmp) after rollback = %q, %v, %v; want temp", data, ok, err)
		}

		// Next append updates key "1" and deletes "tmp".
		good := events("1", 1, 1)
		good.Views = []store.ViewMutation{{
			View:    "balances",
			Version: 1,
			Indexes: spec.Indexes,
			Upserts: []store.ViewRow{{Key: "1", Data: []byte("250"), Indexes: map[string]any{"cents": int64(250)}}},
			Deletes: []string{"tmp"},
		}}
		if _, err := e.s.Append(e.ctx, good, nil); err != nil {
			e.Fatalf("Append updating/deleting views: %v", err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "balances", 0, "1"); err != nil || !ok || string(data) != "250" {
			e.Errorf("GetView(1) = %q, %v, %v; want 250", data, ok, err)
		}
		if _, ok, err := e.s.GetView(e.ctx, "balances", 0, "tmp"); err != nil || ok {
			e.Errorf("GetView(tmp) after delete = %v, %v; want false", ok, err)
		}
	},

	// GetViewsTx, ApplyViewsTx, and ResetView work inside AdvanceShard and
	// Reset transactions.
	"GetViewsTxApplyViewsTxAndResetView": func(e *env) {
		spec1 := store.ViewSpec{Name: "totals", Version: 1}
		spec2 := store.ViewSpec{Name: "totals", Version: 2}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec1}); err != nil {
			e.Fatal(err)
		}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec2}); err != nil {
			e.Fatal(err)
		}
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{
				{View: "totals", Version: 2, Upserts: []store.ViewRow{{Key: "keep", Data: []byte("v2")}}},
			})
		})

		recs, sh := e.sameShard("acc", 3)
		n, err := e.s.AdvanceShard(e.ctx, "totals", sh, 10, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			existing, err := e.s.GetViewsTx(ctx, tx, "totals", 1, []string{"acc", "none"})
			if err != nil {
				return err
			}
			if len(existing) != 0 {
				return fmt.Errorf("expected empty prefetch, got %v", existing)
			}
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{{
				View:    "totals",
				Version: 1,
				Upserts: []store.ViewRow{
					{Key: "acc", Data: fmt.Appendf(nil, "count=%d", len(rs))},
					{Key: "ephemeral", Data: []byte("gone-next")},
				},
			}})
		})
		if err != nil || n != 3 {
			e.Fatalf("AdvanceShard 1 = %d, %v", n, err)
		}
		e.append("acc", 3, 1)
		n, err = e.s.AdvanceShard(e.ctx, "totals", sh, 10, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			existing, err := e.s.GetViewsTx(ctx, tx, "totals", 1, []string{"acc", "ephemeral", "missing"})
			if err != nil {
				return err
			}
			if string(existing["acc"]) != "count=3" || string(existing["ephemeral"]) != "gone-next" || len(existing) != 2 {
				return fmt.Errorf("unexpected prefetch: %v", existing)
			}
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{{
				View:    "totals",
				Version: 1,
				Upserts: []store.ViewRow{{Key: "acc", Data: fmt.Appendf(nil, "%s+%d", existing["acc"], len(rs))}},
				Deletes: []string{"ephemeral"},
			}})
		})
		if err != nil || n != 1 {
			e.Fatalf("AdvanceShard 2 = %d, %v", n, err)
		}
		if data, ok, err := e.s.GetView(e.ctx, "totals", 1, "acc"); err != nil || !ok || string(data) != "count=3+1" {
			e.Errorf("GetView(acc) = %q, %v, %v; want count=3+1", data, ok, err)
		}
		if _, ok, err := e.s.GetView(e.ctx, "totals", 1, "ephemeral"); err != nil || ok {
			e.Errorf("GetView(ephemeral) = %v, %v; want deleted", ok, err)
		}
		_ = recs

		// ResetView empties v1 inside Reset without affecting v2.
		if err := e.s.Reset(e.ctx, "totals", nil, func(ctx context.Context, tx store.Tx) error {
			return e.s.ResetView(ctx, tx, "totals", 1)
		}); err != nil {
			e.Fatalf("Reset with ResetView: %v", err)
		}
		if _, ok, err := e.s.GetView(e.ctx, "totals", 1, "acc"); err != nil || ok {
			e.Errorf("v1 row still exists after ResetView")
		}
		if data, ok, err := e.s.GetView(e.ctx, "totals", 2, "keep"); err != nil || !ok || string(data) != "v2" {
			e.Errorf("v2 row affected by ResetView(v1): %q, %v, %v", data, ok, err)
		}
	},

	// ListView supports primary key ordering (ASC/DESC), range bounds, and
	// keyset pagination.
	"ListViewPrimaryKeyAndPagination": func(e *env) {
		spec := store.ViewSpec{Name: "items", Version: 1}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec}); err != nil {
			e.Fatal(err)
		}
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{{
				View:    "items",
				Version: 1,
				Upserts: []store.ViewRow{
					{Key: "d", Data: []byte("D")},
					{Key: "a", Data: []byte("A")},
					{Key: "c", Data: []byte("C")},
					{Key: "e", Data: []byte("E")},
					{Key: "b", Data: []byte("B")},
				},
			}})
		})
		rowKeys := func(rows []store.ViewRow) []string {
			out := make([]string, len(rows))
			for i, r := range rows {
				out[i] = r.Key
			}
			return out
		}
		// Full ascending & descending.
		asc, err := e.s.ListView(e.ctx, store.ViewQuery{View: "items"})
		if err != nil || !slices.Equal(rowKeys(asc), []string{"a", "b", "c", "d", "e"}) {
			e.Fatalf("ListView ASC = %v, %v", rowKeys(asc), err)
		}
		desc, err := e.s.ListView(e.ctx, store.ViewQuery{View: "items", Desc: true})
		if err != nil || !slices.Equal(rowKeys(desc), []string{"e", "d", "c", "b", "a"}) {
			e.Fatalf("ListView DESC = %v, %v", rowKeys(desc), err)
		}
		// Range bounds on primary key.
		bounded, err := e.s.ListView(e.ctx, store.ViewQuery{
			View: "items", MinOp: store.OpGte, MinVal: "b", MaxOp: store.OpLt, MaxVal: "e",
		})
		if err != nil || !slices.Equal(rowKeys(bounded), []string{"b", "c", "d"}) {
			e.Errorf("ListView [b, e) = %v, %v; want b, c, d", rowKeys(bounded), err)
		}
		eq, err := e.s.ListView(e.ctx, store.ViewQuery{View: "items", MinOp: store.OpEq, MinVal: "c"})
		if err != nil || !slices.Equal(rowKeys(eq), []string{"c"}) || string(eq[0].Data) != "C" {
			e.Errorf("ListView Eq(c) = %+v, %v", eq, err)
		}

		// Keyset pagination ASC (page size 2).
		var paged []string
		q := store.ViewQuery{View: "items", Limit: 2}
		for {
			rows, err := e.s.ListView(e.ctx, q)
			if err != nil {
				e.Fatalf("ListView page ASC: %v", err)
			}
			if len(rows) == 0 {
				break
			}
			paged = append(paged, rowKeys(rows)...)
			q.HasAfter = true
			q.AfterKey = rows[len(rows)-1].Key
		}
		if !slices.Equal(paged, []string{"a", "b", "c", "d", "e"}) {
			e.Errorf("paged ASC = %v, want a..e", paged)
		}

		// Keyset pagination DESC (page size 2).
		paged = nil
		q = store.ViewQuery{View: "items", Desc: true, Limit: 2}
		for {
			rows, err := e.s.ListView(e.ctx, q)
			if err != nil {
				e.Fatalf("ListView page DESC: %v", err)
			}
			if len(rows) == 0 {
				break
			}
			paged = append(paged, rowKeys(rows)...)
			q.HasAfter = true
			q.AfterKey = rows[len(rows)-1].Key
		}
		if !slices.Equal(paged, []string{"e", "d", "c", "b", "a"}) {
			e.Errorf("paged DESC = %v, want e..a", paged)
		}
	},

	// ListView supports all four secondary IndexKinds (string, int64, bool,
	// time) with Equal, Min/Max bounds, Desc, tie-breaking, and keyset
	// pagination.
	"ListViewSecondaryIndexes": func(e *env) {
		indexes := []store.ViewIndex{
			{Name: "status", Kind: store.IndexString},
			{Name: "score", Kind: store.IndexInt64},
			{Name: "active", Kind: store.IndexBool},
			{Name: "created_at", Kind: store.IndexTime},
		}
		spec := store.ViewSpec{Name: "users", Version: 1, Indexes: indexes}
		if _, err := e.s.EnsureViews(e.ctx, []store.ViewSpec{spec}); err != nil {
			e.Fatal(err)
		}
		t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			return e.s.ApplyViewsTx(ctx, tx, []store.ViewMutation{{
				View:    "users",
				Version: 1,
				Indexes: indexes,
				Upserts: []store.ViewRow{
					{Key: "u1", Data: []byte("1"), Indexes: map[string]any{"status": "open", "score": int64(10), "active": true, "created_at": t0}},
					{Key: "u2", Data: []byte("2"), Indexes: map[string]any{"status": "closed", "score": int64(20), "active": false, "created_at": t0.Add(time.Hour)}},
					{Key: "u3", Data: []byte("3"), Indexes: map[string]any{"status": "open", "score": int64(10), "active": true, "created_at": t0.Add(2 * time.Hour)}},
					{Key: "u4", Data: []byte("4"), Indexes: map[string]any{"status": "pending", "score": int64(30), "active": true, "created_at": t0.Add(time.Hour)}},
					// Omitted index values fall back to type defaults ("", 0, false, unix epoch).
					{Key: "u5", Data: []byte("5"), Indexes: map[string]any{}},
				},
			}})
		})
		rowKeys := func(rows []store.ViewRow) []string {
			out := make([]string, len(rows))
			for i, r := range rows {
				out[i] = r.Key
			}
			return out
		}
		paginate := func(base store.ViewQuery) []string {
			e.Helper()
			var out []string
			q := base
			for {
				rows, err := e.s.ListView(e.ctx, q)
				if err != nil {
					e.Fatalf("ListView(%+v): %v", q, err)
				}
				if len(rows) == 0 {
					return out
				}
				out = append(out, rowKeys(rows)...)
				last := rows[len(rows)-1]
				q.HasAfter = true
				q.AfterKey = last.Key
				q.AfterVal = last.Indexes[q.Index]
			}
		}

		// IndexString: Eq + tie-breaking by key + pagination.
		if got := paginate(store.ViewQuery{
			View: "users", Index: "status", IndexKind: store.IndexString,
			MinOp: store.OpEq, MinVal: "open", Limit: 1,
		}); !slices.Equal(got, []string{"u1", "u3"}) {
			e.Errorf("status == open = %v, want u1, u3", got)
		}

		// IndexInt64: DESC with ties (score=10 shared by u1, u3) paginated by 2.
		if got := paginate(store.ViewQuery{
			View: "users", Index: "score", IndexKind: store.IndexInt64, Desc: true, Limit: 2,
		}); !slices.Equal(got, []string{"u4", "u2", "u3", "u1", "u5"}) {
			e.Errorf("score DESC = %v, want u4, u2, u3, u1, u5", got)
		}
		// IndexInt64: range (0, 25].
		if got := paginate(store.ViewQuery{
			View: "users", Index: "score", IndexKind: store.IndexInt64,
			MinOp: store.OpGt, MinVal: int64(0), MaxOp: store.OpLte, MaxVal: int64(25), Limit: 2,
		}); !slices.Equal(got, []string{"u1", "u3", "u2"}) {
			e.Errorf("score in (0, 25] = %v, want u1, u3, u2", got)
		}

		// IndexBool: Eq(true) DESC, and full ASC pagination across false/true.
		if got := paginate(store.ViewQuery{
			View: "users", Index: "active", IndexKind: store.IndexBool,
			MinOp: store.OpEq, MinVal: true, Desc: true, Limit: 2,
		}); !slices.Equal(got, []string{"u4", "u3", "u1"}) {
			e.Errorf("active == true DESC = %v, want u4, u3, u1", got)
		}
		if got := paginate(store.ViewQuery{
			View: "users", Index: "active", IndexKind: store.IndexBool, Limit: 2,
		}); !slices.Equal(got, []string{"u2", "u5", "u1", "u3", "u4"}) {
			e.Errorf("active ASC = %v, want u2, u5, u1, u3, u4", got)
		}

		// IndexTime: range [t0, t0+1h] ASC and DESC with tie at t0+1h (u2, u4).
		if got := paginate(store.ViewQuery{
			View: "users", Index: "created_at", IndexKind: store.IndexTime,
			MinOp: store.OpGte, MinVal: t0, MaxOp: store.OpLte, MaxVal: t0.Add(time.Hour), Limit: 2,
		}); !slices.Equal(got, []string{"u1", "u2", "u4"}) {
			e.Errorf("created_at [t0, t0+1h] ASC = %v, want u1, u2, u4", got)
		}
		if got := paginate(store.ViewQuery{
			View: "users", Index: "created_at", IndexKind: store.IndexTime,
			MinOp: store.OpGte, MinVal: t0, MaxOp: store.OpLte, MaxVal: t0.Add(time.Hour), Desc: true, Limit: 2,
		}); !slices.Equal(got, []string{"u4", "u2", "u1"}) {
			e.Errorf("created_at [t0, t0+1h] DESC = %v, want u4, u2, u1", got)
		}
	},
}
