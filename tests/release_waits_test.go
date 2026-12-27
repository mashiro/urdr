package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// auditTrail is what the handlers of the releases did, by the ID of the stream.
type auditTrail struct {
	mu       sync.Mutex
	versions map[string][]uint64
	changed  chan struct{}
}

func (a *auditTrail) add(id string, version uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !slices.Contains(a.versions[id], version) { // An event can come again after a stop.
		a.versions[id] = append(a.versions[id], version)
	}
	close(a.changed)
	a.changed = make(chan struct{})
}

// wait waits until the stream has n events in the trail.
func (a *auditTrail) wait(t *testing.T, id string, n int, limit time.Duration) {
	t.Helper()
	late := time.After(limit)
	for {
		a.mu.Lock()
		got, changed := len(a.versions[id]), a.changed
		a.mu.Unlock()
		if got >= n {
			return
		}
		select {
		case <-changed:
		case <-late:
			t.Fatalf("%s has %d of %d events after %v", id, got, n, limit)
		}
	}
}

// auditDeposits registers an Action that reads the account of a deposit. It cannot go on
// if the account has an event that its release does not know.
func auditDeposits[S urdr.State[S, E], E proto.Message](app *urdr.App, accounts *urdr.Stream[S, E], get func(E) *testv1.Deposited, trail *auditTrail) {
	urdr.On(urdr.NewAction(app, "audit"), accounts, get, "audit-deposit", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		if _, _, err := accounts.State(ctx, a.ID); err != nil {
			return err
		}
		trail.add(a.ID, a.Version)
		return nil
	})
}

// runs starts the work of an App. The returned function stops it, as a deployment does.
func runs(t *testing.T, app *urdr.App) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

// While the former release still does the work, the later one already stores an event
// that it does not know, in many more accounts than may fail at a time. The other
// accounts do not wait for the switch. It is the same after going back, and the later
// release handles what waited.
func TestWorkGoesOnBesideAReleaseWithANewEvent(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		const accounts = 100 // On 4 shards, where 16 streams each may fail.
		trail := &auditTrail{versions: map[string][]uint64{}, changed: make(chan struct{})}
		want := map[string][]uint64{}
		now := open(nil)
		former := newFormerRelease(open(nil).cell)
		auditDeposits(former.app, former.accounts, (*testv1.FormerAccountEvent).GetDeposited, trail)
		auditDeposits(now.app, now.accounts, (*testv1.AccountEvent).GetDeposited, trail)
		former.start(t)
		if err := now.app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		// Every release accepts commands for the accounts that it knows, and its work
		// goes on.
		meets := func(round string) {
			t.Helper()
			for i := range accounts {
				id := fmt.Sprint(round, "-new-", i)
				storeWithdrawal(t, now, id, 1)
				if _, err := now.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
					t.Fatal(err)
				}
				want[id] = []uint64{1, 3}
			}
			for i := range 24 {
				id := fmt.Sprint(round, "-old-", i)
				if _, err := former.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
					t.Fatal(err)
				}
				want[id] = []uint64{1}
				trail.wait(t, id, 1, 5*time.Second)
			}
		}
		stop := runs(t, former.app)
		meets("first")
		s, err := ops.ReadStatus(ctx, former.app)
		if err != nil || len(s.Groups) != 1 || s.Groups[0].Parked != accounts || s.Groups[0].FullShards != 0 {
			t.Errorf("the status shows %+v, %v, want %d streams that wait", s.Groups, err, accounts)
		}

		// Both run, and then only the later one.
		stopNow := runs(t, now.app)
		urdrtest.Settle(t, now.app)
		stop()
		stopNow()
		// Going back.
		stop = runs(t, former.app)
		meets("again")
		stop()
		runs(t, now.app)
		urdrtest.Settle(t, now.app)

		for id, versions := range want {
			if got := trail.versions[id]; !slices.Equal(got, versions) {
				t.Errorf("the deposits of %s were handled as %v, want %v", id, got, versions)
			}
		}
	})
}
