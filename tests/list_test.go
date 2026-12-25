package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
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
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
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
// events by an operation. A former release cannot read them.
func TestAListOfStoredEvents(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		// More rows than one page of the rebuild has.
		const n = 150
		for i := range n {
			urdrtest.Given(t, old.app, testv1.AccountStreamType, fmt.Sprintf("%03d", i),
				testv1.Opened_builder{Email: fmt.Sprintf("%d@a", i%50)}.AccountEvent(), testv1.Deposited_builder{Amount: int64(i)}.AccountEvent())
		}
		change := func(id string, r *deployment) {
			t.Helper()
			if err := ops.CheckEmission(ctx, r.app); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("%s needs no change: %v", id, err)
			}
			op, err := ops.BeginEmissionChange(ctx, r.app, id)
			if err != nil {
				t.Fatal(err)
			}
			if err := op.Complete(ctx); err != nil {
				t.Fatal(err)
			}
		}
		first := open(nil)
		list, byEmail := newAccountList(first.fixture)
		if _, err := list.Page(ctx, "", 1); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("a list without its rows: %v, want unavailable", err)
		}
		change("first", first)
		page, err := list.Page(ctx, "", 1000)
		if err != nil || len(page.Items) != n || page.Next != "" {
			t.Fatal(len(page.Items), page.Next, err)
		}
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 107", "7@a 57", "7@a 7")

		second := open(nil)
		list, byEmail = newAccountList(second.fixture)
		large := urdr.By(list, "large", func(r *accountRow) bool { return r.GetBalance() >= 148 })
		change("an index", second)
		wantPages(t, with(large.Page, true), "48@a 148", "49@a 149")

		third := open(nil)
		_, byEmail = newAccountList(third.fixture, urdr.WithListVersion[*accountRow]("2"))
		change("a version", third)
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 107", "7@a 57", "7@a 7")
		if _, err := list.Page(ctx, "", 1); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("the former version: %v, want unavailable", err)
		}
		if _, err := third.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "007", Amount: 100}.Build()); err != nil {
			t.Fatal(err)
		}
		wantPages(t, with(byEmail.Page, "7@a"), "7@a 107", "7@a 107", "7@a 57")
	})
}

func TestMisusingAListPanics(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := testv1.NewAccountStream[Account](app)
	list := urdr.NewList(accounts, "accounts", Account.Row)
	urdr.By(list, "email", (*accountRow).GetEmail)
	urdr.NewUnique(app, "emails")
	for name, tc := range map[string]struct {
		fn   func()
		want string
	}{
		"the same list":           {func() { urdr.NewList(accounts, "accounts", Account.Row) }, "already registered"},
		"no name":                 {func() { urdr.NewList(accounts, "", Account.Row) }, "invalid list name"},
		"no row":                  {func() { urdr.NewList[Account, *testv1.AccountEvent, *accountRow](accounts, "none", nil) }, "needs a function"},
		"a unique namespace":      {func() { urdr.NewList(accounts, "emails", Account.Row) }, "unique namespace"},
		"a list's name":           {func() { urdr.NewUnique(app, "accounts") }, "name of a list"},
		"the same index":          {func() { urdr.By(list, "email", (*accountRow).GetEmail) }, "already has the index"},
		"an index without a name": {func() { urdr.By(list, "", (*accountRow).GetEmail) }, "invalid index name"},
		"a version of an index": {func() {
			urdr.By(list, "other", (*accountRow).GetEmail, urdr.WithListVersion[*accountRow]("2"))
		}, "no version of its own"},
		"two orders": {func() {
			urdr.NewList(accounts, "two", Account.Row, urdr.Ascending((*accountRow).GetEmail), urdr.Descending((*accountRow).GetBalance))
		}, "one order"},
	} {
		if v := panics(tc.fn); v == nil || !strings.Contains(fmt.Sprint(v), tc.want) {
			t.Errorf("%s: panic = %v, want one with %q", name, v, tc.want)
		}
	}
}
