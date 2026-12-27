package urdr_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// dueWork cancels orders that nobody paid in time, as docs/API.md shows it. An
// account is an order, and its balance is the time at which it is due. Paying or
// canceling it takes the balance, and with it the row.
type dueWork struct {
	*fixture
	unpaid *accountList
	cancel *urdr.Command[Account, *testv1.NoopRequest]
	// fail returns the error of the next attempt on an order, or nil.
	fail func(id string) error
}

func newDueWork(f *fixture) *dueWork {
	w := &dueWork{fixture: f, fail: func(string) error { return nil }}
	w.unpaid = urdr.NewList(f.accounts, "unpaid", func(a Account, id string) *accountRow {
		if a.Balance == 0 {
			return nil
		}
		return testv1.ListedAccount_builder{AccountId: id, Balance: a.Balance}.Build()
	}, urdr.Ascending((*accountRow).GetBalance))
	w.cancel = urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, _ context.Context, r *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			if err := w.fail(r.GetAccountId()); err != nil {
				return nil, err
			}
			if a.Balance == 0 {
				return nil, connect.NewError(connect.CodeFailedPrecondition, "paid already")
			}
			return urdr.Events(testv1.Withdrawn_builder{Amount: a.Balance}.AccountEvent()), nil
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	return w
}

// look sends a command for each order that is due at now, on at most the given
// number of pages. read runs after each page. It returns the errors by order.
func (w *dueWork) look(ctx context.Context, now int64, pages int, read func()) (map[string]error, error) {
	errs := map[string]error{}
	token := ""
	for range pages {
		page, err := w.unpaid.Page(ctx, token, 5)
		if err != nil {
			return errs, err
		}
		read()
		for _, o := range page.Items {
			if o.GetBalance() > now {
				return errs, nil
			}
			id := o.GetAccountId()
			_, errs[id] = w.cancel.Execute(ctx, testv1.NoopRequest_builder{AccountId: id, CommandId: "unpaid/" + id}.Build())
		}
		if token = page.Next; token == "" {
			break
		}
	}
	return errs, nil
}

func (w *dueWork) left(t *testing.T) int {
	t.Helper()
	page, err := w.unpaid.Page(t.Context(), "", 100)
	if err != nil {
		t.Fatal(err)
	}
	return len(page.Items)
}

// Every process sees the same rows and sends the same command IDs, so each order
// is decided once. One that is paid after the page was read stays paid.
func TestSeveralProcessesDecideDueWorkOnce(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	processes := []*dueWork{newDueWork(f), newDueWork(newFixtureFor(f.db, f.another)), newDueWork(newFixtureFor(f.db, f.another))}
	f.migrate(t)
	const orders, due, paid = 16, 13, "order-03"
	for i := range orders {
		deposit(t, f, fmt.Sprintf("order-%02d", i), int64(i+1))
	}

	var reading, looking sync.WaitGroup
	reading.Add(len(processes))
	all := make(chan struct{})
	errs := make([]map[string]error, len(processes))
	for i, w := range processes {
		looking.Go(func() {
			first := sync.OnceFunc(func() { reading.Done(); <-all })
			defer first()
			var err error
			if errs[i], err = w.look(ctx, due, orders, first); err != nil {
				t.Errorf("process %d: %v", i, err)
			}
		})
	}
	reading.Wait()
	if _, err := f.withdraw.Execute(ctx, withdrawReq(paid, 4)); err != nil {
		t.Error(err)
	}
	close(all)
	looking.Wait()

	for i := range orders {
		id := fmt.Sprintf("order-%02d", i)
		for p := range processes {
			err := errs[p][id]
			if id == paid {
				if connect.CodeOf(err) != connect.CodeFailedPrecondition {
					t.Errorf("process %d canceled the paid %s: %v", p, id, err)
				}
			} else if err != nil {
				t.Errorf("process %d on %s: %v", p, id, err)
			}
		}
		history, err := f.accounts.History(ctx, id, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"urdrtest.v1.DepositRequest"}
		if id == paid {
			want = append(want, "urdrtest.v1.WithdrawRequest")
		} else if i < due {
			want = append(want, "urdrtest.v1.NoopRequest")
		}
		var got []string
		for _, e := range history.Events {
			got = append(got, e.Metadata.Command)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s has the events of %q, want %q", id, got, want)
		}
	}
	if left := processes[0].left(t); left != orders-due {
		t.Errorf("%d orders are left, want the %d that are not due", left, orders-due)
	}
}

// A look that ends early, or a command that fails, leaves the rows to the next
// look. Nothing is lost and nothing overtakes: the earliest are first.
func TestDueWorkBeyondOneLookIsOnlyLater(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	w := newDueWork(newFixture(t))
	w.migrate(t)
	const orders = 12
	for i := range orders {
		deposit(t, w.fixture, fmt.Sprintf("order-%02d", i), int64(i+1))
	}
	failed := false
	w.fail = func(id string) error {
		if id == "order-02" && !failed {
			failed = true
			return connect.NewError(connect.CodeUnavailable, "not now")
		}
		return nil
	}
	for look, want := range []struct {
		sent, left int
		last       string
	}{{5, 8, "order-04"}, {5, 3, "order-08"}, {3, 0, "order-11"}, {0, 0, ""}} {
		errs, err := w.look(ctx, orders, 1, func() {})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := errs[want.last]; len(errs) != want.sent || want.last != "" && !ok {
			t.Errorf("look %d sent commands for %v, want %d up to %s", look, errs, want.sent, want.last)
		}
		if got := w.left(t); got != want.left {
			t.Errorf("look %d left %d orders, want %d", look, got, want.left)
		}
	}
	for i := range orders {
		if id := fmt.Sprintf("order-%02d", i); w.balance(t, id) != 0 {
			t.Errorf("%s was not canceled", id)
		}
	}
}
