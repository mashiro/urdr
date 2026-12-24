package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func changeEmission(t *testing.T, app *urdr.App, id string, opts ...urdr.EmissionChangeOption) {
	t.Helper()
	change, err := app.BeginEmissionChange(t.Context(), id, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := change.Complete(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// deployment is one version of an application on a Cell that others share.
type deployment struct {
	*fixture
	mu      sync.Mutex
	handled []string
}

// onEveryTransport runs a test on the Cell and through its server.
func onEveryTransport(t *testing.T, test func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			db, another := testStore(t)
			test(t, func(wrap func(urdr.Cell) urdr.Cell) *deployment {
				cell := another()
				if err := cell.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if over == "http" {
					srv := httptest.NewServer(cluster.Handler(cell))
					t.Cleanup(srv.Close)
					c, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
					if err != nil {
						t.Fatal(err)
					}
					cell = c
				}
				if wrap != nil {
					cell = wrap(cell)
				}
				return &deployment{fixture: newFixtureFor(db, func() urdr.Cell { return cell })}
			})
		})
	}
}

func (r *deployment) note(what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handled = append(r.handled, what)
}

func (r *deployment) notes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(slices.Values(r.handled))
}

// onMoney registers a required action for the MoneyIn events.
func (r *deployment) onMoney() {
	receipts := urdr.NewAction(r.app, "receipts", urdr.WithRequiredProcessing())
	urdr.On(receipts, r.accounts, (*testv1.AccountEvent).GetMoneyIn, "send-receipt", func(_ context.Context, a urdr.ActionContext, _ *testv1.MoneyIn) error {
		r.note(a.ID)
		return nil
	})
}

func (r *deployment) emails(opts ...urdr.ClaimOption) *urdr.Unique {
	u := urdr.NewUnique(r.app, "email")
	urdr.ClaimUnique(u, r.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if o := e.Event.GetOpened(); o != nil {
			tx.Claim(o.GetEmail())
		}
	}, opts...)
	return u
}

// moneyIn is a command that stores a MoneyIn.
func (r *deployment) moneyIn() func(ctx context.Context, id string) error {
	c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, func(Account, context.Context, *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.MoneyIn_builder{Cents: 100}.AccountEvent()), nil
	})
	return func(ctx context.Context, id string) error {
		_, err := c.Execute(ctx, testv1.GetAccountRequest_builder{AccountId: id}.Build())
		return err
	}
}

// A release with another upcaster neither writes nor takes work until an
// operation makes the Cell follow it. Then the former release does not.
func TestUpcasterVersion(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		observed := func(r *deployment) {
			urdr.Observe(urdr.NewReactor(r.app, "amounts"), r.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				r.note(fmt.Sprint(d.Event.GetDeposited().GetAmount()))
				return nil
			})
		}
		old, next := open(nil), open(nil)
		observed(old)
		observed(next)
		old.accounts.SnapshotEvery(1, "v1")
		next.accounts.SnapshotEvery(1, "v1")
		next.accounts.Upcast("cents", centsInPlace, urdr.WithSameCases)
		old.migrate(t)
		deposit(t, old.fixture, "a", 1)
		next.migrate(t)

		wantCode(t, next.app.CheckEmission(ctx), connect.CodeFailedPrecondition)
		_, err := next.deposit.Execute(ctx, depositReq("a", 2))
		wantCode(t, err, connect.CodeUnavailable)
		run(t, next.app)
		run(t, old.app)
		urdrtest.Settle(t, old.app)
		if got := old.notes(); !slices.Equal(got, []string{"1"}) || len(next.notes()) != 0 {
			t.Fatal("before the change:", got, next.notes())
		}
		saved, err := old.deposit.Execute(ctx, withID(depositReq("a", 3), "saved"))
		if err != nil {
			t.Fatal(err)
		}

		changeEmission(t, next.app, "cents")
		if err := next.app.CheckEmission(ctx); err != nil {
			t.Fatal(err)
		}
		// Its cached contract is out of date, and so is its upcaster.
		_, err = old.deposit.Execute(ctx, depositReq("a", 4))
		wantCode(t, err, connect.CodeUnavailable)
		if again, err := old.deposit.Execute(ctx, withID(depositReq("a", 3), "saved")); err != nil || again.Token != saved.Token {
			t.Fatal("a recorded outcome:", again, err)
		}
		// The snapshot has the state of the former upcaster.
		if res := deposit(t, next.fixture, "a", 5); res.State.Balance != 900 {
			t.Fatal("balance", res.State.Balance, "want 900")
		}
		urdrtest.Settle(t, next.app)
		if got := next.notes(); !slices.Contains(got, "500") {
			t.Fatal("after the change:", got, old.notes())
		}
		if slices.Contains(old.notes(), "5") {
			t.Fatal("the former release got an event of the new contract")
		}
	})
}

// An event with required processing is not stored before its handler is part of
// the contract, and the handler gets every event from then on.
func TestRequiredProcessing(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		oldMoney := old.moneyIn()
		old.migrate(t)
		deposit(t, old.fixture, "a", 1)
		if err := oldMoney(ctx, "before"); err != nil {
			t.Fatal(err)
		}

		next := open(nil)
		next.onMoney()
		money := next.moneyIn()
		next.migrate(t)
		wantCode(t, next.app.CheckEmission(ctx), connect.CodeFailedPrecondition)
		change, err := next.app.BeginEmissionChange(ctx, "receipts")
		if err != nil {
			t.Fatal(err)
		}
		// Only the one case is closed, for every release.
		wantCode(t, oldMoney(ctx, "closed"), connect.CodeUnavailable)
		wantCode(t, money(ctx, "closed"), connect.CodeUnavailable)
		deposit(t, old.fixture, "a", 1)
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(change.Complete(ctx), oldMoney(ctx, "b"), money(ctx, "c")); err != nil {
			t.Fatal(err)
		}
		run(t, next.app)
		urdrtest.Settle(t, next.app)
		if got := next.notes(); !slices.Contains(got, "b") || !slices.Contains(got, "c") {
			t.Fatal(got)
		}

		// A later release without the handler does not end the obligation.
		later := open(nil)
		later.migrate(t)
		changeEmission(t, later.app, "nothing")
		changeEmission(t, later.app, "no-receipts", urdr.WithEndedProcessing("receipts", "send-receipt", "account"))
		contract, err := later.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
		if err != nil || len(contract.GetContract().GetRequired()) != 1 || contract.GetContract().GetRequired()[0].GetUntilOperation() == 0 {
			t.Fatal(contract, err)
		}
	})
}

// A new stream type starts with its required processing. A process that writes
// before anybody has placed the handler gets no event stored.
func TestRequiredProcessingOfANewStreamType(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, another := testStore(t)
	r := &deployment{fixture: newFixtureFor(db, another)}
	r.onMoney()
	if err := r.cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	_, err := r.deposit.Execute(ctx, depositReq("a", 1))
	wantCode(t, err, connect.CodeUnavailable)
	r.migrate(t)
	if err := r.app.CheckEmission(ctx); err != nil {
		t.Fatal(err)
	}
	deposit(t, r.fixture, "a", 1)
}

// A unique namespace that is new for a stream type with events first claims for
// the stored ones, in pages, and also when the answers of the Cell get lost.
func TestClaimsForStoredEvents(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		old.migrate(t)
		const streams = 300
		var wg sync.WaitGroup
		for part := range 10 {
			wg.Go(func() {
				for i := part; i < streams; i += 10 {
					if _, err := old.open.Execute(ctx, openReq(fmt.Sprint(i), fmt.Sprint(i, "@x"))); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		if err := old.accounts.Delete(ctx, "0"); err != nil {
			t.Fatal(err)
		}

		next := open(func(c urdr.Cell) urdr.Cell { return &forgetfulCell{Cell: c} })
		emails := next.emails()
		next.migrate(t)
		change, err := next.app.BeginEmissionChange(ctx, "emails")
		for err != nil && connect.CodeOf(err) == connect.CodeUnavailable {
			change, err = next.app.BeginEmissionChange(ctx, "emails")
		}
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = emails.Lookup(ctx, "1@x")
		wantCode(t, err, connect.CodeUnavailable)
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		for i := range streams {
			owner, ok, err := emails.Lookup(ctx, fmt.Sprint(i, "@x"))
			if err != nil || ok != (i > 0) || ok && owner != fmt.Sprint(i) {
				t.Fatal(i, owner, ok, err)
			}
		}
		_, err = next.open.Execute(ctx, openReq("new", "7@x"))
		wantCode(t, err, connect.CodeAlreadyExists)
		if _, err := next.open.Execute(ctx, openReq("new", "0@x")); err != nil {
			t.Fatal(err)
		}
		// The former release would store events without their claims.
		_, err = old.open.Execute(ctx, openReq("other", "8@x"))
		wantCode(t, err, connect.CodeUnavailable)
	})
}

// forgetfulCell loses the answer to every other call of a change.
type forgetfulCell struct {
	urdr.Cell
	calls atomic.Int64
}

func forget[R any](c *forgetfulCell, out *R, err error) (*R, error) {
	if err == nil && c.calls.Add(1)%2 == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "the answer got lost")
	}
	return out, err
}

func (c *forgetfulCell) BeginEmissionChange(ctx context.Context, r *v.BeginEmissionChangeRequest) (*v.BeginEmissionChangeResponse, error) {
	out, err := c.Cell.BeginEmissionChange(ctx, r)
	return forget(c, out, err)
}

func (c *forgetfulCell) RebuildClaims(ctx context.Context, r *v.RebuildClaimsRequest) (*v.RebuildClaimsResponse, error) {
	out, err := c.Cell.RebuildClaims(ctx, r)
	return forget(c, out, err)
}

func (c *forgetfulCell) ActivateEmission(ctx context.Context, r *v.ActivateEmissionRequest) (*v.ActivateEmissionResponse, error) {
	out, err := c.Cell.ActivateEmission(ctx, r)
	return forget(c, out, err)
}

// Stored events can contradict a new rule. The change then ends without effect.
func TestConflictingClaimsAbortTheChange(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		old.migrate(t)
		for _, id := range []string{"a", "b"} {
			if _, err := old.open.Execute(ctx, openReq(id, "same@x")); err != nil {
				t.Fatal(err)
			}
		}
		next := open(nil)
		next.emails()
		change, err := next.app.BeginEmissionChange(ctx, "emails")
		if err != nil {
			t.Fatal(err)
		}
		_, err = old.open.Execute(ctx, openReq("c", "c@x"))
		wantCode(t, err, connect.CodeUnavailable)
		wantCode(t, change.Complete(ctx), connect.CodeAlreadyExists)
		if _, err := old.open.Execute(ctx, openReq("c", "c@x")); err != nil {
			t.Fatal(err)
		}
		again, err := next.app.BeginEmissionChange(ctx, "emails")
		if err != nil {
			t.Fatal(err)
		}
		wantCode(t, again.Complete(ctx), connect.CodeFailedPrecondition)
	})
}

// Writers of both releases go on during a change of the claim rules. Whatever
// they are told is stored has its claim, and no value has two owners.
func TestClaimRulesChangeUnderWrites(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, next := open(nil), open(nil)
		old.emails()
		emails := next.emails(urdr.WithClaimVersion("again"))
		old.migrate(t)
		if _, err := old.open.Execute(ctx, openReq("first", "first@x")); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		owners := map[string]string{"first@x": "first"}
		stop := make(chan struct{})
		stored := make(chan *deployment)
		var wg sync.WaitGroup
		for w, r := range []*deployment{old, next, old, next} {
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					id, email := fmt.Sprintf("%d-%d", w, i), fmt.Sprintf("%d@x", i)
					_, err := r.open.Execute(ctx, openReq(id, email))
					if slices.Contains([]connect.Code{connect.CodeAlreadyExists, connect.CodeUnavailable, connect.CodeAborted}, connect.CodeOf(err)) {
						continue
					}
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					if other := owners[email]; other != "" {
						t.Errorf("%s and %s own %s", other, id, email)
					}
					owners[email] = id
					mu.Unlock()
					select {
					case stored <- r:
					case <-stop:
						return
					}
				}
			})
		}
		// Both sides of the change have writes, and so does its middle.
		write := func(from *deployment) {
			for n := 0; n < 20; {
				select {
				case r := <-stored:
					if r == from {
						n++
					}
				case <-ctx.Done():
					t.Error(ctx.Err())
					return
				}
			}
		}
		write(old)
		changed := make(chan struct{})
		wg.Go(func() {
			for {
				select {
				case <-stored:
				case <-changed:
					return
				}
			}
		})
		changeEmission(t, next.app, "again")
		close(changed)
		write(next)
		close(stop)
		wg.Wait()
		for email, id := range owners {
			if owner, ok, err := emails.Lookup(ctx, email); err != nil || !ok || owner != id {
				t.Fatalf("%s: %s %v %v, want %s", email, owner, ok, err, id)
			}
		}
	})
}

// Work that is required under the former upcaster holds the change until its
// workers have done it.
func TestChangeWaitsForRequiredProcessing(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		old.onMoney()
		money := old.moneyIn()
		old.migrate(t)
		if err := money(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		next := open(nil)
		next.onMoney()
		next.accounts.Upcast("v1", centsInPlace)
		change, err := next.app.BeginEmissionChange(ctx, "v1")
		if err != nil {
			t.Fatal(err)
		}
		run(t, next.app)
		short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		if err := change.Complete(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("the change did not wait:", err)
		}
		if len(next.notes()) != 0 {
			t.Fatal("the new release handled an event of the former contract")
		}
		run(t, old.app)
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if got := old.notes(); !slices.Equal(got, []string{"a"}) {
			t.Fatal(got)
		}
	})
}

// restoredCell is a connection whose server can come back on another database.
type restoredCell struct{ urdr.Cell }

// A client that stays connected while the Cell is restored has the events of
// the former epoch. It must not decide from them.
func TestRestoreDropsTheKeptState(t *testing.T) {
	t.Parallel()
	before, after := urdrtest.NewCluster(), urdrtest.NewCluster()
	deposited := func(c urdr.Cell, amounts ...int64) *fixture {
		f := newFixtureFor(nil, func() urdr.Cell { return c })
		f.migrate(t)
		for _, n := range amounts {
			deposit(t, f, "a", n)
		}
		return f
	}
	deposited(after, 10, 20)
	conn := &restoredCell{before}
	client := deposited(conn, 1, 2)
	conn.Cell = after
	if res := deposit(t, client, "a", 5); res.State.Balance != 35 {
		t.Fatalf("balance %d, want 35", res.State.Balance)
	}
}
