package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// places is how many accounts without money an email can have.
const places = 3

// Empty lists an account until it gets money.
func (a Account) Empty(id string) *accountRow {
	if a.Balance > 0 {
		return nil
	}
	return a.Row(id)
}

// emptyBefore is what the rows of a former release are.
func (a Account) emptyBefore(id string) *accountRow {
	row := a.Empty(id)
	if row != nil {
		row.SetAccountId("")
	}
	return row
}

func (a Account) OpenOneOf(ctx context.Context, cmd *testv1.OpenRequest, open []*accountRow) ([]*testv1.AccountEvent, error) {
	if len(open) >= places {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s has %d empty accounts", cmd.GetEmail(), len(open))
	}
	return a.OpenAccount(ctx, cmd)
}

// limiter is an App whose accounts are opened by what a list has.
type limiter struct {
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	open     *urdr.Command[Account, *testv1.OpenRequest]
	deposit  *urdr.Command[Account, *testv1.DepositRequest]
	loads    atomic.Int64
}

type listOf func(*urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string]

func byEmail(list *accountList) *urdr.Index[*accountRow, string] {
	return urdr.By(list, "email", (*accountRow).GetEmail)
}

func emptyAccounts(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
	return byEmail(urdr.NewList(accounts, "empty", Account.Empty))
}

func newLimiter(cell urdr.Cell, list listOf) *limiter {
	l := &limiter{app: urdr.New(cell)}
	l.accounts = urdr.NewStream[Account, *testv1.AccountEvent](l.app, "account")
	rows := urdr.RowsBy(list(l.accounts), (*testv1.OpenRequest).GetEmail)
	id := urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId)
	target := urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1")
	l.open = urdr.NewCommandWith(l.accounts, (*testv1.OpenRequest).GetAccountId, func(ctx context.Context, cmd *testv1.OpenRequest) ([]*accountRow, error) {
		l.loads.Add(1)
		return rows(ctx, cmd)
	}, Account.OpenOneOf, id, target)
	l.deposit = urdr.NewCommand(l.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	return l
}

// meddler lets a test do something right before a decision commits, and counts
// the refused ones.
type meddler struct {
	urdr.Cell
	before   func()
	outdated *atomic.Int64
}

func (m *meddler) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if before := m.before; before != nil && len(r.GetReads()) > 0 {
		m.before = nil
		before()
	}
	out, err := m.Cell.CommitAtomic(ctx, r)
	if m.outdated != nil && cellatomic.HasReason(err, cellatomic.RowsOutdatedReason) {
		m.outdated.Add(1)
	}
	return out, err
}

func openWith(id, command, email string) *testv1.OpenRequest {
	return testv1.OpenRequest_builder{AccountId: id, CommandId: command, Email: email}.Build()
}

// Commands in two processes that decide at once never take more places than there
// are, and a rejection is for a full list.
func TestDecidingOnAList(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		apps := []*limiter{newLimiter(open(nil).cell, emptyAccounts), newLimiter(open(nil).cell, emptyAccounts)}
		var wg sync.WaitGroup
		var opened, refused atomic.Int64
		for i := range 16 {
			wg.Go(func() {
				id := fmt.Sprint("a", i)
				_, err := apps[i%2].open.Execute(ctx, openWith(id, "open-"+id, "ada"))
				switch _, decided := urdr.DecisionOf(err); {
				case err == nil:
					opened.Add(1)
				case connect.CodeOf(err) == connect.CodeFailedPrecondition && decided:
					refused.Add(1)
				default:
					t.Error(id, err)
				}
			})
		}
		wg.Wait()
		if opened.Load() != places || refused.Load() != 16-places {
			t.Fatalf("%d are open and %d refused", opened.Load(), refused.Load())
		}
		a := apps[0]
		if _, err := a.open.Execute(ctx, openWith("other", "", "bob")); err != nil {
			t.Fatal("another email:", err)
		}
		// A rejection stays, and a new command finds the place that is free now.
		var in string
		for i := range 16 {
			id := fmt.Sprint("a", i)
			if state, _, err := a.accounts.State(ctx, id); err != nil {
				t.Fatal(err)
			} else if state.Open {
				in = id
			}
		}
		if _, err := a.deposit.Execute(ctx, depositReq(in, 1)); err != nil {
			t.Fatal(err)
		}
		for i := range 16 {
			id := fmt.Sprint("a", i)
			if state, _, _ := a.accounts.State(ctx, id); !state.Open {
				_, err := a.open.Execute(ctx, openWith(id, "open-"+id, "ada"))
				wantCode(t, err, connect.CodeFailedPrecondition)
				break
			}
		}
		if _, err := a.open.Execute(ctx, openWith("new", "open-new", "ada")); err != nil {
			t.Fatal(err)
		}
		_, err := a.open.Execute(ctx, openWith("more", "open-more", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
	})
}

// The input is loaded once, unless rows that it comes from have changed.
func TestLoadingRowsAgain(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		m := &meddler{}
		l := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, emptyAccounts)
		other := newLimiter(open(nil).cell, emptyAccounts)
		opens := func(id, email string) {
			t.Helper()
			if _, err := other.open.Execute(ctx, openWith(id, "", email)); err != nil {
				t.Error(err)
			}
		}
		deposits := func(id string) {
			t.Helper()
			if _, err := other.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
				t.Error(err)
			}
		}
		opens("first", "ada")
		for i, step := range []struct {
			what   string
			before func(id string)
			loads  int64
		}{
			{"nothing", nil, 1},
			{"another value", func(id string) { opens(id+"-bob", "bob"+id) }, 1},
			{"a stream without a row", func(string) { deposits("rich") }, 1},
			{"the command's own stream", func(id string) { deposits(id) }, 1},
			{"the same value", func(id string) { opens(id+"-ada", "ada") }, 2},
		} {
			id := fmt.Sprint("s", i)
			l.loads.Store(0)
			m.before = nil
			if step.before != nil {
				m.before = func() { step.before(id) }
			}
			_, err := l.open.Execute(ctx, openWith(id, "", "ada"))
			if i == 4 {
				// The other command took the last place.
				wantCode(t, err, connect.CodeFailedPrecondition)
			} else if err != nil {
				t.Fatal(step.what, err)
			}
			if got := l.loads.Load(); got != step.loads {
				t.Errorf("%s: %d loads, want %d", step.what, got, step.loads)
			}
			if i > 0 && i < 4 {
				deposits(id) // It makes room.
			}
		}
	})
}

// A command decides on the rows under two values, next to the state of a stream
// that is not in the list.
func TestDecidingOnTwoValues(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		m := &meddler{}
		r := open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m })
		index := emptyAccounts(r.accounts)
		from := urdr.RowsBy(index, func(cmd *testv1.TransferRequest) string { return "email-" + cmd.GetFromId() })
		to := urdr.RowsBy(index, func(cmd *testv1.TransferRequest) string { return "email-" + cmd.GetToId() })
		var seen []string
		transfer := urdr.NewCommand2With(r.accounts, (*testv1.TransferRequest).GetFromId, r.accounts, (*testv1.TransferRequest).GetToId, urdr.LoadBoth(from, to),
			func(_ urdr.Both[Account, Account], _ context.Context, _ *testv1.TransferRequest, in urdr.Loaded[[]*accountRow, []*accountRow]) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				seen = append(seen, fmt.Sprint(len(in.A), len(in.B)))
				event := testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build()
				return urdr.Events(event), urdr.Events(event), nil
			})
		opened := func(id, email string) {
			if _, err := r.open.Execute(ctx, openReq(id, email)); err != nil {
				t.Error(err)
			}
		}
		opened("a", "email-a")
		opened("b", "email-b")
		m.before = func() { opened("c", "email-b") }
		if _, err := transfer.Execute(ctx, testv1.TransferRequest_builder{FromId: "a", ToId: "b"}.Build()); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(seen, ", "); got != "1 1, 1 2" {
			t.Errorf("decided on %q", got)
		}
		_, err := from(ctx, testv1.TransferRequest_builder{FromId: "a"}.Build())
		wantCode(t, err, connect.CodeFailedPrecondition) // Nobody would check these rows.
	})
}

// A command does not decide on a part of the rows.
func TestDecidingOnTooManyRows(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		l := newLimiter(open(nil).cell, func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			return urdr.By(urdr.NewList(accounts, "all", Account.Row), "one", func(*accountRow) string { return "ada" })
		})
		fill := urdr.NewCommand(l.accounts, (*testv1.TransferRequest).GetFromId, func(Account, context.Context, *testv1.TransferRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: strings.Repeat("x", 60<<10)}.Build()}.Build()), nil
		})
		for i := range 18 {
			if _, err := fill.Execute(ctx, testv1.TransferRequest_builder{FromId: fmt.Sprint(i)}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		_, err := l.open.Execute(ctx, openWith("a", "open-a", "ada"))
		wantCode(t, err, connect.CodeResourceExhausted)
		if _, decided := urdr.DecisionOf(err); decided {
			t.Error("the command was decided")
		}
	})
}

// A release that does not have the list yet leaves its rows outdated. A command
// that decides on them makes them first, and does not miss one.
func TestDecidingBesideAReleaseWithoutTheList(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		former := open(nil)
		opened := func(id string) {
			t.Helper()
			if _, err := former.open.Execute(ctx, openReq(id, "ada")); err != nil {
				t.Error(err)
			}
		}
		opened("a")
		m := &meddler{}
		l := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, emptyAccounts)
		if err := ops.PrepareLists(ctx, l.app); err != nil {
			t.Fatal(err)
		}
		m.before = func() { opened("b") }
		if _, err := l.open.Execute(ctx, openWith("c", "", "ada")); err != nil {
			t.Fatal(err)
		}
		if n := l.loads.Load(); n != 2 {
			t.Errorf("%d loads, want 2", n)
		}
		_, err := l.open.Execute(ctx, openWith("d", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)

		// The former release goes on while the new one takes over.
		var wg sync.WaitGroup
		for i := range 24 {
			wg.Go(func() {
				id := fmt.Sprint("t", i)
				if i%2 == 0 {
					if _, err := former.open.Execute(ctx, openReq(id, id)); err != nil {
						t.Error(err)
					}
				} else if _, err := l.open.Execute(ctx, openWith(id, "", id)); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	})
}

// While a release replaces another one, both decide on the version of the list
// that both make, and nobody waits for the other.
func TestDecidingWhileAListChanges(t *testing.T) {
	first := func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
		return byEmail(urdr.NewList(accounts, "empty", Account.emptyBefore))
	}
	second := func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
		former := urdr.NewList(accounts, "empty", Account.emptyBefore)
		byEmail(former)
		return byEmail(urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
	}
	third := func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
		return byEmail(urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2")))
	}
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		var outdated atomic.Int64
		start := func(list listOf) *limiter {
			return newLimiter(open(func(c urdr.Cell) urdr.Cell { return &meddler{Cell: c, outdated: &outdated} }).cell, list)
		}
		// together runs commands of two releases at once and returns how many
		// decisions had to be made again because of outdated rows.
		commands := 0
		together := func(email string, apps ...*limiter) int64 {
			t.Helper()
			outdated.Store(0)
			var wg sync.WaitGroup
			var opened atomic.Int64
			const n = 24
			for i := range n {
				commands++
				id := fmt.Sprint("t", commands)
				wg.Go(func() {
					app := apps[i%len(apps)]
					mail := email
					if i%2 == 0 {
						mail += fmt.Sprint(i) // Most are in nobody's way.
					}
					_, err := app.open.Execute(ctx, openWith(id, "open-"+id, mail))
					if err == nil && i%2 == 1 {
						opened.Add(1)
					} else if err != nil && (connect.CodeOf(err) != connect.CodeFailedPrecondition || i%2 == 0) {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			if opened.Load() != places {
				t.Errorf("%s has %d places", email, opened.Load())
			}
			if outdated.Load() > n {
				t.Errorf("%d commands were decided again %d times", n, outdated.Load())
			}
			return outdated.Load()
		}
		one := start(first)
		together("one", one)
		// The rows of the new version are not there yet.
		two := start(second)
		if n := together("early", one, two); n != 0 {
			t.Errorf("%d decisions on outdated rows before the new ones are made", n)
		}
		if err := ops.PrepareLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		if n := together("both", one, two); n != 0 {
			t.Errorf("%d decisions on outdated rows beside the former release", n)
		}

		// A process of the first release that starts now is no problem, nor is
		// one that comes back after its rows have gone.
		if err := ops.PrepareLists(ctx, start(first).app); err != nil {
			t.Fatal(err)
		}
		if err := ops.RetireLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		one = start(first)
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		together("again", one, two)

		// The release after that can come once the first one has gone.
		three := start(third)
		wantCode(t, ops.PrepareLists(ctx, three.app), connect.CodeFailedPrecondition)
		together("next", two, three)
		// Nobody has to agree on when it is, and the first release can come back.
		together("back", one, two)
		if err := ops.RetireLists(ctx, three.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, three.app); err != nil {
			t.Fatal(err)
		}
		if n := together("alone", two, three); n != 0 {
			t.Errorf("%d decisions on outdated rows after the first release", n)
		}
	})
}

// formerAccount is an account in a release that does not know withdrawals.
type formerAccount struct{ Account }

func (a formerAccount) Apply(e *testv1.AccountEvent) formerAccount {
	if !e.HasWithdrawn() {
		a.Account = a.Account.Apply(e)
	}
	return a
}

// later declares that the lists of a release come from an event that the release
// before it does not know.
type later struct{ urdr.Cell }

func (c later) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	r = proto.CloneOf(r)
	for _, l := range r.GetDeclared().GetLists() {
		l.SetCases(append(l.GetCases(), 99))
	}
	return c.Cell.ExtendEmission(ctx, r)
}

// A release that does not know an event of a stream makes another row of it. It
// must not leave that for the release that does.
func TestDecidingAfterAReleaseThatMissedAnEvent(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		app := urdr.New(open(nil).cell)
		accounts := urdr.NewStream[formerAccount, *testv1.AccountEvent](app, "account")
		byEmail(urdr.NewList(accounts, "empty", formerAccount.Empty))
		touch := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, func(formerAccount, context.Context, *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.AccountEvent_builder{Deposited: &testv1.Deposited{}}.Build()), nil
		})
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		var accountsNow *urdr.Stream[Account, *testv1.AccountEvent]
		l := newLimiter(open(func(c urdr.Cell) urdr.Cell { return later{c} }).cell, func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			accountsNow = accounts
			accounts.SnapshotEvery(100, "2")
			return emptyAccounts(accounts)
		})
		withdraw := urdr.NewCommand(accountsNow, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
		if err := ops.PrepareLists(ctx, l.app); err != nil {
			t.Fatal(err)
		}
		for i := range places {
			id := fmt.Sprint("a", i)
			if _, err := l.open.Execute(ctx, openWith(id, "", "ada")); err != nil {
				t.Fatal(err)
			}
			if _, err := l.deposit.Execute(ctx, depositReq(id, 5)); err != nil {
				t.Fatal(err)
			}
			if _, err := withdraw.Execute(ctx, withdrawReq(id, 5)); err != nil {
				t.Fatal(err)
			}
		}
		if err := ops.CheckEmission(ctx, app); err != nil { // It reads what the lists are now.
			t.Fatal(err)
		}
		if _, err := touch.Execute(ctx, depositReq("a0", 0)); err != nil {
			t.Fatal(err)
		}
		if err := ops.RetireLists(ctx, l.app); err != nil {
			t.Fatal(err)
		}
		_, err := l.open.Execute(ctx, openWith("more", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
	})
}

func TestRowsByRefusesMistakes(t *testing.T) {
	for want, wire := range map[string]func(*urdr.Stream[Account, *testv1.AccountEvent]){
		"needs an index": func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) {
			urdr.RowsBy[*testv1.OpenRequest](emptyAccounts(accounts), nil)
		},
		"needs two functions": func(*urdr.Stream[Account, *testv1.AccountEvent]) {
			urdr.LoadBoth[*testv1.OpenRequest, int, int](nil, nil)
		},
		"needs the former list": func(*urdr.Stream[Account, *testv1.AccountEvent]) {
			urdr.WithFormerList[*accountRow](nil)
		},
		"another version than the former one": func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) {
			former := urdr.NewList(accounts, "empty", Account.emptyBefore)
			urdr.NewList(accounts, "empty", Account.Empty, urdr.WithFormerList(former))
		},
		"another name or stream": func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) {
			former := urdr.NewList(accounts, "before", Account.emptyBefore)
			urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former))
		},
		"which the former list does not have": func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) {
			former := urdr.NewList(accounts, "empty", Account.emptyBefore)
			index := byEmail(urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
			urdr.RowsBy(index, (*testv1.OpenRequest).GetEmail)
		},
	} {
		func() {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.Contains(got, want) {
					t.Errorf("got panic %q, want %q", got, want)
				}
			}()
			wire(urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(urdrtest.NewCluster()), "account"))
		}()
	}
}
