package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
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

// bothReleases is the evidence of a View as two releases see it whose unions have
// different names (formerCell). Otherwise their Views are the same.
type bothReleases struct{ urdr.ViewStore[pgx.Tx] }

func (b bothReleases) Register(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration) (urdr.ViewGeneration, error) {
	own := g.Contract
	g.Contract = "of both"
	out, err := b.ViewStore.Register(ctx, tx, g)
	out.Contract = own
	return out, err
}

func (b bothReleases) Claim(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, positions []string) ([]string, error) {
	g.Contract = "of both"
	return b.ViewStore.Claim(ctx, tx, g, positions)
}

func (b bothReleases) Evidence(ctx context.Context, tx pgx.Tx, own urdr.ViewGeneration, positions []string) (urdr.ViewEvidence, error) {
	contract := own.Contract
	own.Contract = "of both"
	out, err := b.ViewStore.Evidence(ctx, tx, own, positions)
	out.Generation.Contract = contract
	return out, err
}

// viewDeposits registers a tracked View of the deposits. The streams have an upcaster, so
// an event that the release does not know can become one.
func viewDeposits[S urdr.State[S, E], E proto.Message](app *urdr.App, accounts *urdr.Stream[S, E], get func(E) *testv1.Deposited, db urdr.ViewStore[pgx.Tx], trail *auditTrail) {
	view := urdr.NewTrackedView(app, "audit", "v1", db)
	urdr.ProjectBatch(view, accounts, func(_ context.Context, _ pgx.Tx, batch []urdr.Envelope[E]) error {
		for _, e := range batch {
			trail.add(e.ID, e.Version)
		}
		return nil
	}, urdr.WithCase(get))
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
	t.Run("action", func(t *testing.T) {
		testWorkBesideANewEvent(t, func(cell urdr.Cell, now *deployment, trail *auditTrail) *formerRelease {
			former := newFormerRelease(cell)
			auditDeposits(former.app, former.accounts, (*testv1.FormerAccountEvent).GetDeposited, trail)
			auditDeposits(now.app, now.accounts, (*testv1.AccountEvent).GetDeposited, trail)
			return former
		})
	})
	t.Run("view", func(t *testing.T) {
		testWorkBesideANewEvent(t, func(cell urdr.Cell, now *deployment, trail *auditTrail) *formerRelease {
			db := bothReleases{newBooks(t)}
			former := newConvertingRelease(cell)
			now.accounts.Upcast("1", func(e *testv1.AccountEvent) *testv1.AccountEvent { return e })
			viewDeposits(former.app, former.accounts, (*testv1.FormerAccountEvent).GetDeposited, db, trail)
			viewDeposits(now.app, now.accounts, (*testv1.AccountEvent).GetDeposited, db, trail)
			return former
		})
	})
}

func testWorkBesideANewEvent(t *testing.T, releases func(former urdr.Cell, now *deployment, trail *auditTrail) *formerRelease) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		const accounts = 100 // On 4 shards, where 16 streams each may fail.
		trail := &auditTrail{versions: map[string][]uint64{}, changed: make(chan struct{})}
		want := map[string][]uint64{}
		now := open(nil)
		former := releases(open(nil).cell, now, trail)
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

// retriedCell counts how often a worker got each event again that had failed.
type retriedCell struct {
	urdr.Cell
	mu    *sync.Mutex
	again map[string]int
}

func (c retriedCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	out, err := c.Cell.PullDelivery(ctx, r)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, f := range out.GetFailures() {
		c.again[f.GetPosition()]++
	}
	return out, err
}

// A View of every case has to handle the event, although a decision may ignore it.
// So the former release does not get it again and again.
func TestAViewWaitsForAnIgnorableEvent(t *testing.T) {
	for name, converts := range map[string]bool{"every case": false, "an upcaster": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				retried := retriedCell{mu: new(sync.Mutex), again: map[string]int{}}
				cell := open(func(c urdr.Cell) urdr.Cell { retried.Cell = c; return retried }).cell
				now := open(nil)
				urdr.Ignorable(now.accounts, (*testv1.AccountEvent).GetWithdrawn)
				former := newFormerRelease(cell)
				var cases []urdr.ProjectOption[*testv1.FormerAccountEvent]
				if converts {
					former = newConvertingRelease(cell)
					now.accounts.Upcast("1", func(e *testv1.AccountEvent) *testv1.AccountEvent { return e })
					cases = append(cases, urdr.WithCase((*testv1.FormerAccountEvent).GetDeposited))
				}
				trail := &auditTrail{versions: map[string][]uint64{}, changed: make(chan struct{})}
				view := urdr.NewTrackedView(former.app, "audit", "v1", bothReleases{newBooks(t)})
				urdr.ProjectBatch(view, former.accounts, func(_ context.Context, _ pgx.Tx, batch []urdr.Envelope[*testv1.FormerAccountEvent]) error {
					for _, e := range batch {
						trail.add(e.ID, e.Version)
					}
					return nil
				}, cases...)
				former.start(t)
				runs(t, former.app)
				storeWithdrawal(t, now, "new", 1)
				trail.wait(t, "new", 1, 5*time.Second)
				// The shard takes turns with what a worker can retry.
				for i := range 40 {
					id := fmt.Sprint(i)
					if _, err := former.deposit.Execute(awaitCtx(t), depositReq(id, 1)); err != nil {
						t.Fatal(err)
					}
					trail.wait(t, id, 1, 5*time.Second)
				}
				s, err := ops.ReadStatus(awaitCtx(t), former.app)
				if err != nil || s.Groups[0].Parked != 1 {
					t.Errorf("the status shows %+v, %v, want one stream that waits", s.Groups, err)
				}
				retried.mu.Lock()
				defer retried.mu.Unlock()
				for position, n := range retried.again {
					t.Errorf("the former release got the event at %s again %d times", position, n)
				}
			})
		})
	}
}
