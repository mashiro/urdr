package urdr_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// Row lists an account that has an email.
func (a Account) Row(id string) *testv1.ListedAccount {
	if a.Email == "" {
		return nil
	}
	return testv1.ListedAccount_builder{AccountId: id, Email: a.Email, Balance: a.Balance}.Build()
}

type (
	accountRow  = testv1.ListedAccount
	accountList = urdr.List[*accountRow]
)

func newAccountList(r *fixture, opts ...urdr.ListOption[*accountRow]) (*accountList, *urdr.Index[*accountRow, string]) {
	list := urdr.NewList(r.accounts, "accounts", Account.Row, opts...)
	return list, urdr.By(list, "email", (*accountRow).GetEmail, urdr.Descending((*accountRow).GetBalance))
}

// wantPages reads pages of two rows and compares "email balance" of each.
func wantPages(t *testing.T, read func(ctx context.Context, token string, size int32, opts ...urdr.PageOption) (urdr.Page[*accountRow], error), want ...string) {
	t.Helper()
	var got []string
	for token := ""; ; {
		page, err := read(t.Context(), token, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range page.Items {
			got = append(got, fmt.Sprint(row.GetEmail(), " ", row.GetBalance()))
		}
		if token = page.Next; token == "" {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the list has %q, want %q", got, want)
	}
}

func with[V any](read func(context.Context, V, string, int32, ...urdr.PageOption) (urdr.Page[*accountRow], error), value V) func(context.Context, string, int32, ...urdr.PageOption) (urdr.Page[*accountRow], error) {
	return func(ctx context.Context, token string, size int32, opts ...urdr.PageOption) (urdr.Page[*accountRow], error) {
		return read(ctx, value, token, size, opts...)
	}
}

func TestAListHasEveryCommandThatReturned(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		f := open(nil)
		list, byEmail := newAccountList(f.fixture)
		overdrawn := urdr.By(list, "overdrawn", func(r *accountRow) bool { return r.GetBalance() < 0 })
		transfer := urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId,
			func(_ urdr.Both[Account, Account], _ context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				return urdr.Events(testv1.Withdrawn_builder{Amount: cmd.GetAmount()}.AccountEvent()), urdr.Events(testv1.Deposited_builder{Amount: cmd.GetAmount()}.AccountEvent()), nil
			}, urdr.WithoutAuthorization)
		wantPages(t, list.Page)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range []string{"c", "a", "b"} {
			must(f.open.Execute(ctx, openReq(id, "x@a")))
		}
		must(f.open.Execute(ctx, openReq("d", "y@a")))
		must(f.open.Execute(ctx, openReq("hidden", "")))
		wantPages(t, with(byEmail.Page, "x@a"), "x@a 0", "x@a 0", "x@a 0")
		must(f.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "a", Amount: 5}.Build()))
		must(f.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "b", Amount: 30}.Build()))
		wantPages(t, list.Page, "x@a 5", "x@a 30", "x@a 0", "y@a 0")
		wantPages(t, with(byEmail.Page, "x@a"), "x@a 30", "x@a 5", "x@a 0")

		// Both streams of a command, and a negative value.
		must(transfer.Execute(ctx, testv1.TransferRequest_builder{FromId: "c", ToId: "a", Amount: 100}.Build()))
		wantPages(t, with(byEmail.Page, "x@a"), "x@a 105", "x@a 30", "x@a -100")
		wantPages(t, with(overdrawn.Page, true), "x@a -100")
		wantPages(t, with(overdrawn.Page, false), "x@a 105", "x@a 30", "y@a 0")

		// A command that is refused changes nothing.
		if _, err := f.withdraw.Execute(ctx, testv1.WithdrawRequest_builder{AccountId: "b", Amount: 31}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal(err)
		}
		// Neither the events of a test nor a deleted stream are special.
		urdrtest.Given(t, f.app, testv1.AccountStreamType, "b", testv1.Withdrawn_builder{Amount: 1}.AccountEvent())
		if err := f.accounts.Delete(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		wantPages(t, with(byEmail.Page, "x@a"), "x@a 29", "x@a -100")

		// The generated query.
		query := testv1.NewAccountServiceListAccountsQuery(byEmail, urdr.WithPageSize(1, 1))
		answer, err := query(ctx, testv1.ListAccountsRequest_builder{Email: "x@a", PageSize: 10}.Build())
		if err != nil || len(answer.GetAccounts()) != 1 || answer.GetAccounts()[0].GetAccountId() != "b" || answer.GetNextPageToken() == "" {
			t.Fatal(answer, err)
		}
		answer, err = query(ctx, testv1.ListAccountsRequest_builder{Email: "x@a", PageToken: answer.GetNextPageToken()}.Build())
		if err != nil || len(answer.GetAccounts()) != 1 || answer.GetAccounts()[0].GetAccountId() != "c" || answer.GetNextPageToken() != "" {
			t.Fatal(answer, err)
		}

		for name, read := range map[string]func() error{
			"a negative size": func() error { _, err := list.Page(ctx, "", -1); return err },
			"another token":   func() error { _, err := list.Page(ctx, "bm8", 1); return err },
			"a long value":    func() error { _, err := byEmail.Page(ctx, strings.Repeat("x", 513), "", 1); return err },
		} {
			if err := read(); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("%s: %v, want invalid_argument", name, err)
			}
		}
		// The command fails, because its row cannot be found by this value.
		if _, err := f.open.Execute(ctx, openReq("long", strings.Repeat("x", 513))); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("a long value in a row: %v, want invalid_argument", err)
		}
	})
}

// A new list, another index and another version get the rows of the stored
// events while every release goes on.
func TestAListOfStoredEvents(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		deposit := func(r *deployment, id string, amount int64) {
			t.Helper()
			must(r.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: id, Amount: amount}.Build()))
		}
		old := open(nil)
		// More rows than one transaction stores.
		const n = 150
		for i := range n {
			urdrtest.Given(t, old.app, testv1.AccountStreamType, fmt.Sprintf("%03d", i),
				testv1.Opened_builder{Email: fmt.Sprintf("%d@a", i%50)}.AccountEvent(), testv1.Deposited_builder{Amount: int64(i)}.AccountEvent())
		}
		first := open(nil)
		list, byEmail := newAccountList(first.fixture)
		if _, err := list.Page(ctx, "", 1); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("a list without its rows: %v, want unavailable", err)
		}
		deposit(old, "007", 1)
		deposit(first, "057", 1)
		// Two processes make the rows.
		other := open(nil)
		newAccountList(other.fixture)
		done := make(chan error)
		go func() { done <- ops.PrepareLists(ctx, other.app) }()
		must(nil, ops.PrepareLists(ctx, first.app))
		must(nil, <-done)
		page, err := list.Page(ctx, "", 1000)
		if err != nil || len(page.Items) != n || page.Next != "" {
			t.Fatal(len(page.Items), page.Next, err)
		}
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 107", "7@a 58", "7@a 8")

		// The former release does not know the list.
		deposit(old, "007", 1000)
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 1008", "7@a 107", "7@a 58")
		must(old.open.Execute(ctx, openReq("new", "7@a")))
		must(nil, old.accounts.Delete(ctx, "107"))
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 1008", "7@a 58", "7@a 0")

		second := open(nil)
		list2, byEmail2 := newAccountList(second.fixture, urdr.WithListVersion[*accountRow]("2"))
		large := urdr.By(list2, "large", func(r *accountRow) bool { return r.GetBalance() >= 148 })
		must(nil, ops.PrepareLists(ctx, second.app))
		wantPages(t, with(large.Page, true), "7@a 1008", "48@a 148", "49@a 149")
		deposit(first, "058", 1000)
		deposit(second, "059", 1000)
		deposit(old, "060", 1000)
		wantPages(t, with(large.Page, true), "7@a 1008", "8@a 1058", "9@a 1059", "10@a 1060", "48@a 148", "49@a 149")
		wantPages(t, with(byEmail.Page, "9@a"), "9@a 1059", "9@a 109", "9@a 9")
		wantPages(t, with(byEmail.Page, "10@a"), "10@a 1060", "10@a 110", "10@a 10")

		// A process that still needs the former version gets it back.
		retireLists(t, second.cell, "2")
		wantPages(t, with(byEmail2.Page, "9@a"), "9@a 1059", "9@a 109", "9@a 9")
		if _, err := byEmail.Page(ctx, "9@a", "", 1); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("a list that was retired: %v, want unavailable", err)
		}
		deposit(first, "009", 1)
		must(nil, ops.PrepareLists(ctx, first.app))
		wantPages(t, with(byEmail.Page, "9@a"), "9@a 1059", "9@a 109", "9@a 10")
		wantPages(t, with(byEmail2.Page, "9@a"), "9@a 1059", "9@a 109", "9@a 10")
	})
}

// A running App makes the rows that nobody asks for, also when they are too many
// for a page.
func TestARunningAppMakesTheRows(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, r := open(nil), open(nil)
		list, _ := newAccountList(r.fixture)
		if _, err := list.Page(ctx, "", 1); err != nil {
			t.Fatalf("a list of a stream type without events: %v", err)
		}
		const n = 300
		for i := range n {
			urdrtest.Given(t, old.app, testv1.AccountStreamType, fmt.Sprintf("%03d", i), testv1.Opened_builder{Email: "x@a"}.AccountEvent())
		}
		page, err := list.Page(ctx, "", 1000)
		if err != nil || len(page.Items) != n {
			t.Fatal(len(page.Items), err)
		}
		next := open(nil)
		later, _ := newAccountList(next.fixture, urdr.WithListVersion[*accountRow]("2"))
		urdrtest.Run(t, next.app)
		for {
			page, err := later.Page(ctx, "", 1000)
			if err == nil && len(page.Items) == n {
				return
			}
			if err == nil || connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatal(len(page.Items), err)
			}
			if ctx.Err() != nil {
				t.Fatal("the App has not made the rows")
			}
			runtime.Gosched()
		}
	})
}

// tally is a state that Apply changes in place.
type tally struct{ Deposits map[string]int64 }

func (t tally) Apply(e *testv1.AccountEvent) tally {
	if t.Deposits == nil {
		t.Deposits = map[string]int64{}
	}
	if e.WhichEvent() == testv1.AccountEvent_Deposited_case {
		t.Deposits["all"] += e.GetDeposited().GetAmount()
	}
	return t
}

func TestARowOfAStateThatApplyChangesInPlace(t *testing.T) {
	app := urdr.New(urdrtest.NewCluster())
	accounts := testv1.NewAccountStream[tally](app)
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, func(_ tally, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.Deposited_builder{Amount: cmd.GetAmount()}.AccountEvent()), nil
	}, urdr.WithoutAuthorization)
	list := urdr.NewList(accounts, "accounts", func(t tally, id string) *accountRow {
		return testv1.ListedAccount_builder{Email: id, Balance: t.Deposits["all"]}.Build()
	})
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"a 5", "a 10", "a 15"} {
		if _, err := deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: "a", Amount: 5}.Build()); err != nil {
			t.Fatal(err)
		}
		wantPages(t, list.Page, want)
	}
}

// fillPart is a Cell that ends the call after the first rows of stored events.
type fillPart struct {
	urdr.Cell
	stop func()
}

func (c fillPart) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	out, err := c.Cell.StoreRows(ctx, r)
	if len(r.GetRows()) > 0 {
		c.stop()
	}
	return out, err
}

// Another process goes on where one has stopped between the parts of a page. It
// does so while commands change the streams.
func TestAnInterruptedListIsWhole(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		const n = 150
		for i := range n {
			urdrtest.Given(t, old.app, testv1.AccountStreamType, fmt.Sprintf("%03d", i), testv1.Opened_builder{Email: "x@a"}.AccountEvent())
		}
		// A page of these rows takes several transactions.
		large := strings.Repeat("x", 60<<10)
		newList := func(r *deployment) *accountList {
			return urdr.NewList(r.accounts, "large", func(a Account, id string) *accountRow {
				return testv1.ListedAccount_builder{AccountId: id, Email: large, Balance: a.Balance}.Build()
			})
		}
		part, stop := context.WithCancel(ctx)
		first := open(func(c urdr.Cell) urdr.Cell { return fillPart{c, stop} })
		newList(first)
		if err := ops.PrepareLists(part, first.app); err == nil {
			t.Fatal("the first process was not interrupted")
		}
		busy, end := context.WithCancel(ctx)
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Go(func() {
				for i := w; busy.Err() == nil; i += 4 {
					if _, err := old.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: fmt.Sprintf("%03d", i%n), Amount: 1}.Build()); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		second := open(nil)
		list := newList(second)
		err := ops.PrepareLists(ctx, second.app)
		end()
		wg.Wait()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for token := ""; ; {
			page, err := list.Page(ctx, token, 1000)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range page.Items {
				got[row.GetAccountId()] = row.GetBalance()
			}
			if token = page.Next; token == "" {
				break
			}
		}
		if len(got) != n {
			t.Fatalf("the list has %d streams of %d", len(got), n)
		}
		for id, balance := range got {
			if state, _, err := old.accounts.State(ctx, id); err != nil || state.Balance != balance {
				t.Fatalf("%s has %d in the list and %d by its events: %v", id, balance, state.Balance, err)
			}
		}
	})
}

// A page is there however many rows another release has left behind, and while
// it goes on.
func TestAPageBehindManyCommands(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, r := open(nil), open(nil)
		list, _ := newAccountList(r.fixture)
		wantPages(t, list.Page)
		const n, writers = 2500, 16
		each := func(do func(id string) error) {
			var wg sync.WaitGroup
			for w := range writers {
				wg.Go(func() {
					for i := w; i < n; i += writers {
						if err := do(fmt.Sprintf("%04d", i)); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
		}
		each(func(id string) error {
			_, err := old.open.Execute(ctx, openReq(id, id+"@a"))
			return err
		})
		busy, end := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() {
			for i := 0; busy.Err() == nil; i++ {
				if _, err := old.deposit.Execute(ctx, depositReq(fmt.Sprintf("%04d", i%n), 1)); err != nil {
					t.Error(err)
					return
				}
			}
		})
		if _, err := old.deposit.Execute(ctx, depositReq("0007", 1000)); err != nil {
			t.Error(err)
		}
		page, err := list.Page(ctx, "", 1000)
		end()
		wg.Wait()
		if err != nil || len(page.Items) != 1000 || page.Items[7].GetBalance() < 1000 {
			t.Fatal(len(page.Items), err)
		}
	})
}

// The commands of the reader's own release change the rows that it makes.
func TestAPageBesideItsOwnRelease(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, r := open(nil), open(nil)
		list, _ := newAccountList(r.fixture)
		wantPages(t, list.Page)
		const n, writers = 600, 48
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				for i := w; i < n; i += writers {
					id := fmt.Sprintf("%03d", i)
					if _, err := old.open.Execute(ctx, openReq(id, id+"@a")); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		busy, end := context.WithCancel(ctx)
		for w := range writers {
			wg.Go(func() {
				for busy.Err() == nil {
					if _, err := r.deposit.Execute(ctx, depositReq(fmt.Sprintf("%03d", w*n/writers), 1)); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		began := time.Now()
		page, err := list.Page(ctx, "", 1000)
		took := time.Since(began)
		end()
		wg.Wait()
		if err != nil || len(page.Items) != n || took > 5*time.Second {
			t.Fatal(len(page.Items), took, err)
		}
		if page, err = list.Page(ctx, "", 1000); err != nil {
			t.Fatal(err)
		}
		for _, row := range page.Items {
			if state, _, err := r.accounts.State(ctx, row.GetAccountId()); err != nil || state.Balance != row.GetBalance() {
				t.Errorf("%s has %d in the list and %d by its events: %v", row.GetAccountId(), row.GetBalance(), state.Balance, err)
			}
		}
	})
}

// retireLists lets all lists go but those of a version, as if nobody had used them
// for long.
func retireLists(t *testing.T, cell urdr.Cell, version string) {
	t.Helper()
	at, err := cell.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	declared := proto.CloneOf(at.GetContract())
	declared.SetListNumber(0)
	declared.SetGenerations(nil)
	declared.SetLists(slices.DeleteFunc(declared.GetLists(), func(l *v.ListVersion) bool {
		return version == "" || !strings.HasPrefix(l.GetVersion(), version+"#")
	}))
	for _, l := range declared.GetLists() {
		l.SetNumber(0)
		l.SetReady(false)
	}
	for more := true; more; {
		out, err := cell.RetireLists(t.Context(), v.RetireListsRequest_builder{SourceEpoch: at.GetSourceEpoch(), Declared: declared}.Build())
		if err != nil {
			t.Fatal(err)
		}
		more = out.GetMore()
	}
}

// retires counts the calls that remove former lists. The first ones leave some.
type retires struct {
	urdr.Cell
	calls chan struct{}
	left  *atomic.Int32
}

func (c retires) RetireLists(ctx context.Context, r *v.RetireListsRequest) (*v.RetireListsResponse, error) {
	out, err := c.Cell.RetireLists(ctx, r)
	if c.calls != nil {
		c.calls <- struct{}{}
	}
	if err == nil && c.left.Add(-1) >= 0 {
		out.SetMore(true)
	}
	return out, err
}

// The rows of a list go to the end, also when it was the last one and the
// process that began has stopped.
func TestRemovingTheLastListGoesOn(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		list, _ := newAccountList(old.fixture)
		deposit(t, old.fixture, "a", 1)
		wantPages(t, list.Page)
		retireLists(t, old.cell, "")
		calls, left := make(chan struct{}, 8), new(atomic.Int32)
		left.Store(2)
		next := open(func(c urdr.Cell) urdr.Cell { return retires{c, calls, left} })
		deposit(t, next.fixture, "a", 1)
		for range 3 {
			select {
			case <-calls:
			case <-ctx.Done():
				t.Fatal("nobody goes on with the removal")
			}
		}
	})
}

// A row that comes out differently without another version is found, however
// many others there are.
func TestAListOfOtherCode(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		newAccountList(old.fixture)
		const n = 300
		for i := range n {
			urdrtest.Given(t, old.app, testv1.AccountStreamType, fmt.Sprintf("%03d", i), testv1.Opened_builder{Email: "x@a"}.AccountEvent())
		}
		if err := ops.PrepareLists(ctx, old.app); err != nil {
			t.Fatal(err)
		}
		check := func(opts ...urdr.ListOption[*accountRow]) error {
			next := open(nil)
			list := urdr.NewList(next.accounts, "accounts", func(a Account, id string) *accountRow {
				row := a.Row(id)
				if id == "271" {
					row.SetBalance(-1)
				}
				return row
			}, opts...)
			urdr.By(list, "email", (*accountRow).GetEmail, urdr.Descending((*accountRow).GetBalance))
			for range 10 { // Each call compares another page.
				if err := ops.PrepareLists(ctx, next.app); err != nil {
					return err
				}
			}
			return nil
		}
		err := check()
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), "WithListVersion") || !strings.Contains(err.Error(), `"271"`) {
			t.Fatal(err)
		}
		if err := check(urdr.WithListVersion[*accountRow]("2")); err != nil {
			t.Fatal(err)
		}
	})
}

// The panic of a row ends neither the process nor its start.
func TestARowThatPanics(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, r := open(nil), open(nil)
		urdrtest.Given(t, old.app, testv1.AccountStreamType, "a", testv1.Opened_builder{Email: "x@a"}.AccountEvent())
		urdr.NewList(r.accounts, "accounts", func(Account, string) *accountRow { panic("no row") }, urdr.WithListVersion[*accountRow]("panics"))
		err := ops.PrepareLists(ctx, r.app)
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), `"a"`) || strings.Contains(err.Error(), "goroutine") {
			t.Fatal(err)
		}
	})
}

// slowRepair is a Cell that takes no repaired rows until the test ends.
type slowRepair struct {
	urdr.Cell
	asked chan struct{}
}

func (c slowRepair) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	if len(r.GetRows()) == 0 || r.HasFill() {
		return c.Cell.StoreRows(ctx, r)
	}
	select {
	case c.asked <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAPageDoesNotWaitForTheNextReader(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		asked := make(chan struct{}, 1)
		old, r := open(nil), open(func(c urdr.Cell) urdr.Cell { return slowRepair{c, asked} })
		list, _ := newAccountList(r.fixture)
		wantPages(t, list.Page)
		urdrtest.Given(t, old.app, testv1.AccountStreamType, "a", testv1.Opened_builder{Email: "x@a"}.AccountEvent())
		for range 2 {
			wantPages(t, list.Page, "x@a 0")
		}
		select {
		case <-asked:
		case <-ctx.Done():
			t.Fatal("nobody stores the row")
		}
		if err := r.app.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// Before Migrate a stream type with required processing has no owner, and its
// list is not in the contract.
func TestPreparingAListBeforeItsStreamType(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		r := open(nil)
		r.onMoney()
		list, _ := newAccountList(r.fixture)
		err := ops.PrepareLists(ctx, r.app)
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), "App.Migrate") {
			t.Fatal(err)
		}
		r.migrate(t)
		if err := ops.PrepareLists(ctx, r.app); err != nil {
			t.Fatal(err)
		}
		deposit(t, r.fixture, "a", 5)
		wantPages(t, list.Page) // The account has no email.
	})
}

func TestMisusingAListPanics(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := testv1.NewAccountStream[Account](app)
	list := urdr.NewList(accounts, "accounts", Account.Row)
	urdr.By(list, "email", (*accountRow).GetEmail)
	urdr.NewUnique(app, "accounts") // Unique values have names of their own.
	for name, tc := range map[string]struct {
		fn   func()
		want string
	}{
		"the same list":           {func() { urdr.NewList(accounts, "accounts", Account.Row) }, "already registered"},
		"no name":                 {func() { urdr.NewList(accounts, "", Account.Row) }, "invalid list name"},
		"no row":                  {func() { urdr.NewList[Account, *testv1.AccountEvent, *accountRow](accounts, "none", nil) }, "needs a function"},
		"the same index":          {func() { urdr.By(list, "email", (*accountRow).GetEmail) }, "already has the index"},
		"an index without a name": {func() { urdr.By(list, "", (*accountRow).GetEmail) }, "invalid index name"},
		"a version of an index": {func() {
			urdr.By(list, "other", (*accountRow).GetEmail, urdr.WithListVersion[*accountRow]("2"))
		}, "no version of its own"},
		"two orders": {func() {
			urdr.NewList(accounts, "two", Account.Row, urdr.Ascending((*accountRow).GetEmail), urdr.Descending((*accountRow).GetBalance))
		}, "one order"},
	} {
		if got := panics(tc.fn); got == nil || !strings.Contains(fmt.Sprint(got), tc.want) {
			t.Errorf("%s: panic = %v, want one with %q", name, got, tc.want)
		}
	}
}
