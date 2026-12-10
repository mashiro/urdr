package urdr_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func TestLateJoiningProjectionReceivesWorkAndLeavingReassignsIt(t *testing.T) {
	t.Parallel()
	f := newFixtureOn(t, []poolOption{maxConns(32)})
	f.migrate(t)
	makeApp := func(counter *atomic.Int64) *urdr.App {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		p := urdr.NewBackground(app, "distributed")
		urdr.On(p, accounts, func(context.Context, store.Tx, urdr.Envelope[*testv1.AccountEvent]) error { counter.Add(1); return nil })
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		return app
	}
	var first, late atomic.Int64
	a := makeApp(&first)
	urdrtest.Run(t, a)
	next := 0
	write := func() {
		for range 16 {
			next++
			if _, err := f.deposit.Execute(t.Context(), depositReq(fmt.Sprintf("worker-%d", next), 1)); err != nil {
				t.Fatal(err)
			}
		}
		urdrtest.Settle(t, a)
	}
	write()
	if first.Load() == 0 {
		t.Fatal("first process did no work")
	}
	b := makeApp(&late)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); b.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	eventually(t, "late joining process receives projection groups", func() bool { write(); return late.Load() > 0 })
	cancel()
	eventually(t, "departing worker unregisters", func() bool {
		var n int
		if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM urdr_workers WHERE scope LIKE 'urdr:proj:distributed/%'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	})
	before := first.Load()
	write()
	if first.Load() <= before {
		t.Fatal("remaining process did not recover departed work")
	}
}
