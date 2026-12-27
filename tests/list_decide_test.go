package urdr_test

import (
	"context"
	"fmt"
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
	}, Account.OpenOneOf, id, target, urdr.WithoutAuthorization)
	l.deposit = urdr.NewCommand(l.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	return l
}

// meddler lets a test do something right before a decision commits, and counts
// the refused ones.
type meddler struct {
	urdr.Cell
	before  func()
	reading func() // It runs before every read of rows.
	// stored has the versions of the list that rows were stored of.
	stored   []string
	outdated *atomic.Int64
}

func (m *meddler) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	if !slices.Contains(m.stored, r.GetVersion()) {
		m.stored = append(m.stored, r.GetVersion())
	}
	return m.Cell.StoreRows(ctx, r)
}

func (m *meddler) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	if m.reading != nil {
		m.reading()
	}
	return m.Cell.ListRows(ctx, r)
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
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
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

// A prepared request is decided on the rows that are there when it commits, and
// its own row is in the list.
func TestDecidingAPreparedRequestOnAList(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		var late meddler
		l := newLimiter(open(func(cell urdr.Cell) urdr.Cell { late.Cell = cell; return &late }).cell, emptyAccounts)
		client := testv1.NewAccountServiceOpenClient(path(t, "direct", nil, serveOpen(l.open)).commands)
		execute := func(id string) error {
			t.Helper()
			req, err := client.Prepare(ctx, openWith(id, "open-"+id, "ada"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.Execute(ctx, req)
			return err
		}
		for i := range places - 1 {
			if err := execute(fmt.Sprint("a", i)); err != nil {
				t.Fatal(err)
			}
		}
		// Another command takes the last place before this one commits.
		late.before = func() {
			if err := execute("faster"); err != nil {
				t.Error(err)
			}
		}
		err := execute("slower")
		if _, decided := urdr.DecisionOf(err); connect.CodeOf(err) != connect.CodeFailedPrecondition || !decided {
			t.Errorf("a command without a place = %v, want its rejection", err)
		}
		err = execute("later")
		if _, decided := urdr.DecisionOf(err); connect.CodeOf(err) != connect.CodeFailedPrecondition || !decided {
			t.Errorf("a command on a full list = %v, want its rejection", err)
		}
	})
}

// The input is loaded once, unless rows that it comes from have changed.
func TestLoadingRowsAgain(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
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
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		m := &meddler{}
		r := open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m })
		index := emptyAccounts(r.accounts)
		from := urdr.RowsBy(index, func(cmd *testv1.TransferRequest) string { return "email-" + cmd.GetFromId() })
		to := urdr.RowsBy(index, func(cmd *testv1.TransferRequest) string { return "email-" + cmd.GetToId() })
		var seen []string
		type rows struct{ from, to []*accountRow }
		load := func(ctx context.Context, cmd *testv1.TransferRequest) (in rows, err error) {
			if in.from, err = from(ctx, cmd); err != nil {
				return in, err
			}
			in.to, err = to(ctx, cmd)
			return in, err
		}
		transfer := urdr.NewCommand2With(r.accounts, (*testv1.TransferRequest).GetFromId, r.accounts, (*testv1.TransferRequest).GetToId, load,
			func(_ urdr.Both[Account, Account], _ context.Context, _ *testv1.TransferRequest, in rows) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				seen = append(seen, fmt.Sprint(len(in.from), len(in.to)))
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
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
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
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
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
					return
				}
				// Under load it can fail, and is then sent again.
				_, err := l.open.Execute(ctx, openWith(id, "open-"+id, id))
				for connect.CodeOf(err) == connect.CodeUnavailable || connect.CodeOf(err) == connect.CodeAborted {
					_, err = l.open.Execute(ctx, openWith(id, "open-"+id, id))
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	})
}

// openTogether runs commands of releases at once and returns how many decisions
// had to be made again because of outdated rows.
func openTogether(ctx context.Context, t *testing.T, outdated *atomic.Int64, email string, apps ...*limiter) int64 {
	t.Helper()
	outdated.Store(0)
	var wg sync.WaitGroup
	var opened atomic.Int64
	const n = 24
	for i := range n {
		id := fmt.Sprint(email, i)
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
				t.Error(email, i%len(apps), err)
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

// TestDecidingRepairsNoMoreThanItNeeds has a release that no longer makes the
// former rows leave one of them outdated. The first release then runs beside the
// one between them, whose own rows it leaves outdated.
func TestDecidingRepairsNoMoreThanItNeeds(t *testing.T) {
	versions := func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
		former := urdr.NewList(accounts, "empty", Account.emptyBefore)
		byEmail(former)
		return byEmail(urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
	}
	for name, c := range map[string]struct {
		first, between, last listOf
		// busy has the first release store an event before every read of rows.
		busy bool
	}{
		"its own rows are enough": {
			func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
				return byEmail(urdr.NewList(a, "empty", Account.emptyBefore))
			}, versions,
			func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
				return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2")))
			}, false,
		},
		// Its rows could not be compared with the ones of the first release.
		"another state": {withState("1", Account.Empty), withState("2", Account.Empty, "1"), withState("2", Account.Empty), true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				m := &meddler{}
				one, last := newLimiter(open(nil).cell, c.first), newLimiter(open(nil).cell, c.last)
				between := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, c.between)
				for _, l := range []*limiter{one, between} {
					if err := ops.PrepareLists(ctx, l.app); err != nil {
						t.Fatal(err)
					}
				}
				own := slices.Clone(m.stored)
				if len(own) != 1 {
					t.Fatalf("the release makes its rows of the versions %q", own)
				}
				if _, err := last.open.Execute(ctx, openWith("left", "", "left")); err != nil {
					t.Fatal(err)
				}
				change := func() {
					if _, err := one.deposit.Execute(ctx, depositReq("left", 1)); err != nil {
						t.Error(err)
					}
				}
				change()
				if c.busy {
					m.reading = change
				}
				m.stored = nil
				_, err := between.open.Execute(ctx, openWith("beside", "", "beside"))
				if err != nil && !c.busy {
					t.Error(err)
				}
				if !slices.Equal(m.stored, own) {
					t.Errorf("the command stored rows of the versions %q, want %q alone", m.stored, own)
				}
			})
		})
	}
}

// While a release replaces another one, both decide on the version of the list
// that both make, and nobody waits for the other.
func TestDecidingWhileAListChanges(t *testing.T) {
	t.Parallel()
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
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		var outdated atomic.Int64
		start := func(list listOf) *limiter {
			return newLimiter(open(func(c urdr.Cell) urdr.Cell { return &meddler{Cell: c, outdated: &outdated} }).cell, list)
		}
		together := func(email string, apps ...*limiter) int64 {
			t.Helper()
			return openTogether(ctx, t, &outdated, email, apps...)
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

		// It has left rows of the first version outdated, which the release between
		// them makes as well. The other rows are outdated again whenever the first
		// release stores an event.
		if _, err := three.open.Execute(ctx, openWith("left", "", "left")); err != nil {
			t.Fatal(err)
		}
		m := &meddler{}
		beside := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, second)
		if err := ops.PrepareLists(ctx, beside.app); err != nil {
			t.Fatal(err)
		}
		m.reading = func() {
			if _, err := one.deposit.Execute(ctx, depositReq("back0", 1)); err != nil {
				t.Error(err)
			}
		}
		if _, err := beside.open.Execute(ctx, openWith("beside", "", "beside")); err != nil {
			t.Error("beside a busy former release:", err)
		}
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

func TestRowsByRefusesMistakes(t *testing.T) {
	for want, wire := range map[string]func(*urdr.Stream[Account, *testv1.AccountEvent]){
		"needs an index": func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) {
			urdr.RowsBy[*testv1.OpenRequest](emptyAccounts(accounts), nil)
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

// earlier declares the lists of a release that does not know withdrawals.
type earlier struct{ urdr.Cell }

func (c earlier) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	r = proto.CloneOf(r)
	for _, l := range r.GetDeclared().GetLists() {
		l.SetCases(slices.DeleteFunc(l.GetCases(), func(c int32) bool {
			return c == int32((&testv1.AccountEvent{}).ProtoReflect().Descriptor().Fields().ByName("withdrawn").Number())
		}))
	}
	return c.Cell.ExtendEmission(ctx, r)
}

// A release that does not know an event makes other rows of its streams. If it may
// ignore the event, the one that knows it makes the same for that release, and
// nobody waits. Otherwise its rows are no ground for a decision.
func TestDecidingBesideAReleaseThatMissesAnEvent(t *testing.T) {
	for name, snapshots := range map[string]bool{"events": false, "snapshots": true} {
		for matters, ignorable := range map[string]bool{"matters": false, "ignorable": true} {
			t.Run(name+"/"+matters, func(t *testing.T) { testMissedEvent(t, snapshots, ignorable) })
		}
	}
}

// otherVersion gives a list of the tests another version, as other events do.
var otherVersion = urdr.WithSameRowsAsState[*accountRow]("other")

func testMissedEvent(t *testing.T, snapshots, ignorable bool) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		start := func() (*urdr.App, *urdr.Command[formerAccount, *testv1.DepositRequest]) {
			app := urdr.New(open(func(c urdr.Cell) urdr.Cell { return earlier{c} }).cell)
			accounts := urdr.NewStream[formerAccount, *testv1.AccountEvent](app, "account")
			if snapshots {
				accounts.SnapshotEvery(2, "1")
			}
			byEmail(urdr.NewList(accounts, "empty", formerAccount.Empty, otherVersion))
			touch := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, func(formerAccount, context.Context, *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
				return urdr.Events(testv1.AccountEvent_builder{Deposited: &testv1.Deposited{}}.Build()), nil
			})
			must(nil, ops.PrepareLists(ctx, app))
			return app, touch
		}
		former, touch := start()
		var now *urdr.Stream[Account, *testv1.AccountEvent]
		var outdated atomic.Int64
		l := newLimiter(open(func(c urdr.Cell) urdr.Cell { return &meddler{Cell: c, outdated: &outdated} }).cell, func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			now = a
			if ignorable {
				urdr.Ignorable(a, (*testv1.AccountEvent).GetWithdrawn)
			}
			if !snapshots {
				return emptyAccounts(a)
			}
			a.SnapshotEvery(2, "2")
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithSameRowsAsState[*accountRow]("1")))
		})
		withdraw := urdr.NewCommand(now, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
		must(nil, ops.PrepareLists(ctx, l.app))
		must(nil, ops.CheckEmission(ctx, former)) // It reads which lists there are now.
		for i := range places {
			id := fmt.Sprint("a", i)
			must(l.open.Execute(ctx, openWith(id, "", "ada")))
			must(l.deposit.Execute(ctx, depositReq(id, 5)))
			must(withdraw.Execute(ctx, withdrawReq(id, 5)))
			must(touch.Execute(ctx, depositReq(id, 0)))
			must(l.deposit.Execute(ctx, depositReq(id, 5)))
			must(withdraw.Execute(ctx, withdrawReq(id, 5)))
		}
		// For the former release none of them is empty.
		must(nil, ops.CheckLists(ctx, former))
		again, _ := start()
		must(nil, ops.CheckLists(ctx, again))
		_, err := l.open.Execute(ctx, openWith("more", "", "ada"))
		if ignorable {
			must(nil, err)
		} else {
			wantCode(t, err, connect.CodeFailedPrecondition)
		}
		if n := outdated.Load(); n > 0 {
			t.Errorf("%d decisions on outdated rows", n)
		}
		// Without it, the rows are the ones of the release that knows the event.
		must(nil, ops.RetireLists(ctx, l.app))
		must(nil, ops.PrepareLists(ctx, l.app))
		must(nil, ops.CheckLists(ctx, l.app))
		_, err = l.open.Execute(ctx, openWith("last", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
	})
}

// The former release has another Apply. Its rows must not stay in the list of the
// release that comes after it.
func TestDecidingAfterAReleaseWithAnotherApply(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		app := urdr.New(open(nil).cell)
		accounts := urdr.NewStream[formerAccount, *testv1.AccountEvent](app, "account")
		accounts.SnapshotEvery(100, "1")
		byEmail(urdr.NewList(accounts, "empty", formerAccount.Empty))
		touch := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, func(formerAccount, context.Context, *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.AccountEvent_builder{Deposited: &testv1.Deposited{}}.Build()), nil
		})
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		var now *urdr.Stream[Account, *testv1.AccountEvent]
		l := newLimiter(open(nil).cell, func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			now = a
			a.SnapshotEvery(100, "2")
			return emptyAccounts(a)
		})
		withdraw := urdr.NewCommand(now, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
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
		if err := ops.CheckEmission(ctx, app); err != nil {
			t.Fatal(err)
		}
		if _, err := touch.Execute(ctx, depositReq("a0", 0)); err != nil {
			t.Fatal(err)
		}
		if err := ops.RetireLists(ctx, l.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, l.app); err != nil {
			t.Error("PrepareLists:", err)
		}
		_, err := l.open.Execute(ctx, openWith("more", "", "ada"))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || err == nil {
			t.Error("a fourth empty account was opened:", err)
		}
	})
}

// A release that was refused is started again with the former list.
func TestAddingTheFormerListLater(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		first := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			return byEmail(urdr.NewList(a, "empty", Account.emptyBefore))
		}
		without := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2")))
		}
		with := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			former := urdr.NewList(a, "empty", Account.emptyBefore)
			byEmail(former)
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
		}
		prepare := func(l listOf) error { return ops.PrepareLists(ctx, newLimiter(open(nil).cell, l).app) }
		if err := prepare(first); err != nil {
			t.Fatal(err)
		}
		wantCode(t, prepare(without), connect.CodeFailedPrecondition)
		if err := prepare(with); err != nil {
			t.Fatal("corrected:", err)
		}
		if err := prepare(first); err != nil {
			t.Error("a process of the former release starts again:", err)
		}
	})
}

// Nobody makes the rows of both releases any more.
func TestAReleaseComesBackTooLate(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		first := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			return byEmail(urdr.NewList(a, "empty", Account.emptyBefore))
		}
		without := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2")))
		}
		with := func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			former := urdr.NewList(a, "empty", Account.emptyBefore)
			byEmail(former)
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, with).app); err != nil {
			t.Fatal(err)
		}
		three := newLimiter(open(nil).cell, without).app
		if err := ops.RetireLists(ctx, three); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, three); err != nil {
			t.Fatal(err)
		}
		wantCode(t, ops.PrepareLists(ctx, newLimiter(open(nil).cell, first).app), connect.CodeFailedPrecondition)
	})
}

// The order of the index changes with the release.
func TestRowsHaveTheOrderOfTheRelease(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		row := func(a Account, id string) *accountRow { return a.Row(id) }
		deposits := map[*urdr.App]*urdr.Command[Account, *testv1.DepositRequest]{}
		wire := func(cell urdr.Cell, second bool) (*urdr.App, *urdr.Command[Account, *testv1.OpenRequest], *[]string) {
			app := urdr.New(cell)
			s := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			one := func(*accountRow) string { return "x" }
			list := urdr.NewList(s, "all", row, urdr.Ascending((*accountRow).GetEmail))
			index := urdr.By(list, "one", one)
			if second {
				list = urdr.NewList(s, "all", row, urdr.Ascending((*accountRow).GetBalance), urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(list))
				index = urdr.By(list, "one", one)
			}
			deposits[app] = urdr.NewCommand(s, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
			seen := new([]string)
			return app, urdr.NewCommandWith(s, (*testv1.OpenRequest).GetAccountId, urdr.RowsBy(index, func(*testv1.OpenRequest) string { return "x" }),
				func(a Account, ctx context.Context, cmd *testv1.OpenRequest, rows []*accountRow) ([]*testv1.AccountEvent, error) {
					*seen = nil
					for _, r := range rows {
						*seen = append(*seen, fmt.Sprint(r.GetEmail(), r.GetBalance()))
					}
					return a.OpenAccount(ctx, cmd)
				}), seen
		}
		r := open(nil)
		first, opens, _ := wire(r.cell, false)
		if err := ops.PrepareLists(ctx, first); err != nil {
			t.Fatal(err)
		}
		app, cmd, seen := wire(open(nil).cell, true)
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		for i, mail := range []string{"a", "b"} {
			if _, err := opens.Execute(ctx, openWith(mail, "", mail)); err != nil {
				t.Fatal(err)
			}
			if _, err := deposits[first].Execute(ctx, depositReq(mail, int64(10-i))); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := cmd.Execute(ctx, openWith("c", "", "c")); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(*seen) != "[b9 a10]" {
			t.Errorf("not in the order of the index: %v", *seen)
		}
	})
}

// The release before has the list without the index, and does not decide on it.
func TestDecidingOnANewIndex(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		app := urdr.New(open(nil).cell)
		urdr.NewList(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), "empty", Account.Empty)
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		for i, list := range []listOf{emptyAccounts, func(accounts *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			former := urdr.NewList(accounts, "empty", Account.Empty)
			return byEmail(urdr.NewList(accounts, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
		}} {
			l := newLimiter(open(nil).cell, list)
			if err := ops.PrepareLists(ctx, l.app); err != nil {
				t.Fatal(err)
			}
			email := fmt.Sprint("ada", i)
			for j := range places {
				if _, err := l.open.Execute(ctx, openWith(fmt.Sprint(email, j), "", email)); err != nil {
					t.Fatal(err)
				}
			}
			_, err := l.open.Execute(ctx, openWith(email, "", email))
			wantCode(t, err, connect.CodeFailedPrecondition)
			if err := ops.RetireLists(ctx, app); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// A command reads the rows under a value as often as it likes, but not under any
// number of them.
func TestDecidingOnManyValues(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		r := open(nil)
		rows := urdr.RowsBy(emptyAccounts(r.accounts), (*testv1.TransferRequest).GetToId)
		values := 1
		many := urdr.NewCommandWith(r.accounts, (*testv1.TransferRequest).GetFromId, func(ctx context.Context, _ *testv1.TransferRequest) (int, error) {
			for i := range 17 {
				if _, err := rows(ctx, testv1.TransferRequest_builder{ToId: fmt.Sprint(i % values)}.Build()); err != nil {
					return 0, err
				}
			}
			return 0, nil
		}, func(Account, context.Context, *testv1.TransferRequest, int) ([]*testv1.AccountEvent, error) {
			return nil, nil
		})
		if _, err := many.Execute(ctx, testv1.TransferRequest_builder{FromId: "a"}.Build()); err != nil {
			t.Error(err)
		}
		values = 17
		_, err := many.Execute(ctx, testv1.TransferRequest_builder{FromId: "a"}.Build())
		wantCode(t, err, connect.CodeResourceExhausted)
	})
}

func withoutFormer(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
	return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2")))
}
func firstRelease(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
	return byEmail(urdr.NewList(a, "empty", Account.emptyBefore))
}

// A refused release is rolled back. The one before starts another process.
func TestARefusedReleaseLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		prepare := func(l listOf) error { return ops.PrepareLists(ctx, newLimiter(open(nil).cell, l).app) }
		if err := prepare(firstRelease); err != nil {
			t.Fatal(err)
		}
		wantCode(t, prepare(withoutFormer), connect.CodeFailedPrecondition)
		if err := prepare(firstRelease); err != nil {
			t.Error("the release that runs starts another process:", err)
		}
	})
}

// kept keeps the message of an event and changes it in place.
type kept struct{ O *testv1.Opened }

func (k kept) Apply(e *testv1.AccountEvent) kept {
	if e.HasOpened() {
		k.O = e.GetOpened()
	} else if e.HasDeposited() {
		k.O.SetEmail(k.O.GetEmail() + "+")
	}
	return k
}
func (k kept) Row(id string) *accountRow {
	if k.O == nil {
		return nil
	}
	return Account{Open: true, Email: k.O.GetEmail()}.Row(id)
}

func TestRowsOfAnotherReleaseLeaveTheStateAlone(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		wire := func(cell urdr.Cell, former bool) (*urdr.App, *urdr.Command[kept, *testv1.OpenRequest]) {
			app := urdr.New(cell)
			s := urdr.NewStream[kept, *testv1.AccountEvent](app, "account")
			var opts []urdr.ListOption[*accountRow]
			if former {
				opts = append(opts, otherVersion)
			}
			urdr.NewList(s, "all", kept.Row, opts...)
			return app, urdr.NewCommand(s, (*testv1.OpenRequest).GetAccountId, func(_ kept, _ context.Context, c *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
				return urdr.Events(testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: c.GetEmail()}.Build()}.Build(),
					testv1.AccountEvent_builder{Deposited: &testv1.Deposited{}}.Build()), nil
			})
		}
		former, _ := wire(open(func(c urdr.Cell) urdr.Cell { return earlier{c} }).cell, true)
		if err := ops.PrepareLists(ctx, former); err != nil {
			t.Fatal(err)
		}
		now, cmd := wire(open(nil).cell, false)
		if err := ops.PrepareLists(ctx, now); err != nil {
			t.Fatal(err)
		}
		res, err := cmd.Execute(ctx, openWith("a", "", "ada"))
		if err != nil {
			t.Fatal(err)
		}
		if got := res.State.O.GetEmail(); got != "ada+" {
			t.Errorf("the result has %q", got)
		}
		if err := ops.CheckLists(ctx, former); err != nil {
			t.Error("former:", err)
		}
		if err := ops.CheckLists(ctx, now); err != nil {
			t.Error("now:", err)
		}
	})
}

type strict struct{ Account }

func (s strict) Apply(e *testv1.AccountEvent) strict {
	if !e.HasEvent() {
		panic("an event without a case")
	}
	s.Account = s.Account.Apply(e)
	return s
}

func TestTheFormerRowsPanic(t *testing.T) {
	ctx := awaitCtx(t)
	_, another := testStore(t)
	wire := func(cell urdr.Cell, former bool) (*urdr.App, *urdr.Stream[strict, *testv1.AccountEvent]) {
		app := urdr.New(cell)
		s := urdr.NewStream[strict, *testv1.AccountEvent](app, "account")
		var opts []urdr.ListOption[*accountRow]
		if former {
			opts = append(opts, otherVersion)
		}
		urdr.NewList(s, "all", strict.Row, opts...)
		return app, s
	}
	c := another()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	former, _ := wire(earlier{c}, true)
	if err := ops.PrepareLists(ctx, former); err != nil {
		t.Fatal(err)
	}
	now, s := wire(another(), false)
	withdraw := urdr.NewCommand(s, (*testv1.DepositRequest).GetAccountId, func(strict, context.Context, *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{Withdrawn: &testv1.Withdrawn{}}.Build()), nil
	})
	if err := ops.PrepareLists(ctx, now); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if p := recover(); p != nil {
			t.Error("a command of the new release panicked:", p)
		}
	}()
	if _, err := withdraw.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Error(err)
	}
}

// twice sends what another process of the release sends at the same time.
type twice struct {
	urdr.Cell
	n int
}

func (c *twice) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	c.n++
	if c.n == 1 {
		if _, err := c.Cell.ExtendEmission(ctx, r); err != nil {
			return nil, fmt.Errorf("the other process: %w", err)
		}
	}
	return c.Cell.ExtendEmission(ctx, r)
}

func TestStartingTogetherDuringAnOperation(t *testing.T) {
	ctx := awaitCtx(t)
	_, another := testStore(t)
	c := another()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	wire := func(cell urdr.Cell, upcast string, third, decide bool) (*urdr.App, *urdr.Stream[Account, *testv1.AccountEvent]) {
		app := urdr.New(cell)
		index := emptyAccounts(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
		o := urdr.NewStream[Account, *testv1.AccountEvent](app, "other")
		if upcast != "" {
			o.Upcast(upcast, func(e *testv1.AccountEvent) *testv1.AccountEvent { return e })
		}
		if third {
			// Its claim rule or cases need the end of the operation.
			urdr.NewStream[Account, *testv1.AccountEvent](app, "third")
		}
		if decide {
			urdr.RowsBy(index, (*testv1.OpenRequest).GetEmail)
		}
		return app, o
	}
	first, o := wire(c, "", false, false)
	if _, err := urdr.NewCommand(o, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount).Execute(ctx, openWith("o", "", "o")); err != nil {
		t.Fatal(err)
	}
	if err := ops.PrepareLists(ctx, first); err != nil {
		t.Fatal(err)
	}
	next, _ := wire(another(), "2", false, false)
	if _, err := ops.BeginEmissionChange(ctx, next, "op"); err != nil {
		t.Fatal(err)
	}
	alone, _ := wire(another(), "", true, false)
	if err := ops.PrepareLists(ctx, alone); err != nil {
		t.Error("without a new use:", err)
	}
	p, _ := wire(&twice{Cell: another()}, "", true, true)
	if err := ops.PrepareLists(ctx, p); err != nil {
		t.Error("start beside a process of the same release:", err)
	}
	p2, _ := wire(another(), "", true, true)
	if err := ops.PrepareLists(ctx, p2); err != nil {
		t.Error("the next process:", err)
	}
}

// The rule has gone, and the list stays. Then the list changes and gets a rule.
func TestARuleThatHasGone(t *testing.T) {
	ctx := awaitCtx(t)
	_, another := testStore(t)
	c := another()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first := newLimiter(c, firstRelease).app
	if err := ops.PrepareLists(ctx, first); err != nil {
		t.Fatal(err)
	}
	// While it runs, it can record that its commands decide.
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	app := urdr.New(another())
	firstRelease(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
	for _, f := range []func(context.Context, *urdr.App) error{ops.PrepareLists, ops.RetireLists} {
		if err := f(ctx, app); err != nil {
			t.Fatal(err)
		}
	}
	if err := ops.PrepareLists(ctx, newLimiter(another(), withoutFormer).app); err != nil {
		t.Error("nobody else decides on the list:", err)
	}
}

// The other release retires the lists too early. A process of the former one goes on.
func TestRetiringTheListOfARunningRelease(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := t.Context()
		var index *urdr.Index[*accountRow, string]
		one := newLimiter(open(nil).cell, func(a *urdr.Stream[Account, *testv1.AccountEvent]) *urdr.Index[*accountRow, string] {
			index = firstRelease(a)
			return index
		})
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if _, err := one.open.Execute(ctx, openWith("a", "", "ada")); err != nil {
			t.Fatal(err)
		}
		two := newLimiter(open(nil).cell, withoutFormer)
		if err := ops.RetireLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); one.app.Run(run) }()
		defer func() { stop(); <-done }()
		var err, page error
		for range 90 {
			_, err = one.open.Execute(ctx, openWith("b", "", "ada"))
			_, page = index.Page(ctx, "ada", "", 10)
			if err == nil && page == nil {
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Error("after 45 s: command:", err, "\npage:", page)
	})
}

// A process that does not call PrepareLists, until the obstacle has gone.
func TestARefusedReleaseGoesOnLater(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		one := newLimiter(open(nil).cell, firstRelease)
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if _, err := one.open.Execute(ctx, openWith("a", "", "ada")); err != nil {
			t.Fatal(err)
		}
		two := newLimiter(open(nil).cell, withoutFormer)
		_, err := two.open.Execute(ctx, openWith("b", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), "WithFormerList") {
			t.Error("the reason is missing:", err)
		}
		if _, err := two.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Error("a command that decides on no list:", err)
		}
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); two.app.Run(run) }()
		defer func() { stop(); <-done }()
		// Another job of the new release retires the former one.
		if err := ops.RetireLists(ctx, newLimiter(open(nil).cell, withoutFormer).app); err != nil {
			t.Fatal(err)
		}
		for range 20 {
			if _, err = two.open.Execute(ctx, openWith("b", "", "ada")); err == nil {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Error("never comes back:", err)
	})
}

type during struct {
	urdr.Cell
	do func()
}

func (c *during) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	if do := c.do; do != nil {
		c.do = nil
		do()
	}
	return c.Cell.ExtendEmission(ctx, r)
}

// Two releases that cannot run side by side start at the same moment.
func TestTwoReleasesStartTogether(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		one := newLimiter(open(nil).cell, firstRelease)
		m := &during{do: func() {
			if err := ops.PrepareLists(ctx, one.app); err != nil {
				t.Error("first:", err)
			}
		}}
		two := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, withoutFormer)
		if err := ops.PrepareLists(ctx, two.app); err == nil {
			t.Error("both releases have started")
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, firstRelease).app); err != nil {
			t.Error("another process of the first:", err)
		}
	})
}

// Both versions are there without a rule. Then both releases get one at the same moment.
func TestTwoReleasesGetARuleTogether(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		for _, l := range []listOf{firstRelease, withoutFormer} {
			app := urdr.New(open(nil).cell)
			l(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
			if err := ops.PrepareLists(ctx, app); err != nil {
				t.Fatal(err)
			}
		}
		one := newLimiter(open(nil).cell, firstRelease)
		m := &during{do: func() {
			if err := ops.PrepareLists(ctx, one.app); err != nil {
				t.Error("first:", err)
			}
		}}
		two := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, withoutFormer)
		if err := ops.PrepareLists(ctx, two.app); err == nil {
			t.Error("both releases have started")
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, firstRelease).app); err != nil {
			t.Error("another process of the first:", err)
		}
	})
}

// A refused release does not record its rule, also when its version is there.
func TestARefusedReleaseRecordsNoRule(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		app := urdr.New(open(nil).cell)
		withoutFormer(urdr.NewStream[Account, *testv1.AccountEvent](app, "account")) // The version is there without a rule.
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, firstRelease).app); err != nil {
			t.Fatal(err)
		}
		two := newLimiter(open(nil).cell, withoutFormer)
		if err := ops.PrepareLists(ctx, two.app); err == nil {
			t.Error("not refused")
		}
		// Its rows are there, so the Cell checks a decision as always.
		if _, err := two.open.Execute(ctx, openWith("b", "b", "ada")); err != nil {
			t.Error(err)
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, firstRelease).app); err != nil {
			t.Error("the refused release has left something:", err)
		}
	})
}

// intruder runs another command right before each decision on the stream a. It
// goes on when that has ended, or when it waits.
type intruder struct {
	urdr.Cell
	send func(n int)
	// apart is set when the other command is of another process. It never waits
	// for this one, so it always ends first.
	apart bool
	n     int
	sent  sync.WaitGroup
}

func (c *intruder) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if len(r.GetReads()) > 0 && r.GetDecisions()[0].GetStreamId() == "a" {
		c.n++
		n, done := c.n, make(chan struct{})
		c.sent.Go(func() {
			defer close(done)
			c.send(n)
		})
		var waits <-chan time.Time
		if !c.apart && n > 1 { // Nothing waits for a command that has not lost yet.
			waits = time.After(30 * time.Millisecond)
		}
		select {
		case <-done:
		case <-waits:
		}
	}
	return c.Cell.CommitAtomic(ctx, r)
}

// A command that has lost once is the next one within its App. The others wait,
// whether they decide on the rows, too, or only change them.
func TestACommandIsNotOvertakenForever(t *testing.T) {
	for _, only := range []string{"decides", "changes"} {
		t.Run(only, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				in := new(intruder)
				app := urdr.New(open(func(c urdr.Cell) urdr.Cell { in.Cell = c; return in }).cell)
				accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
				rows := urdr.RowsBy(emptyAccounts(accounts), (*testv1.OpenRequest).GetEmail)
				place := urdr.NewCommandWith(accounts, (*testv1.OpenRequest).GetAccountId, rows, func(a Account, ctx context.Context, cmd *testv1.OpenRequest, _ []*accountRow) ([]*testv1.AccountEvent, error) {
					return a.OpenAccount(ctx, cmd)
				})
				deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
				const others = 10
				for i := range others {
					if _, err := place.Execute(ctx, openWith(fmt.Sprint("there", i+1), "", "ada")); err != nil {
						t.Fatal(err)
					}
				}
				in.send = func(n int) {
					var err error
					if only == "decides" {
						_, err = place.Execute(ctx, openWith(fmt.Sprint("new", n), "", "ada"))
					} else {
						_, err = deposit.Execute(ctx, depositReq(fmt.Sprint("there", n), 1))
					}
					if err != nil {
						t.Error("another command:", err)
					}
				}
				if _, err := place.Execute(ctx, openWith("a", "", "ada")); err != nil {
					t.Error(err)
				}
				in.sent.Wait()
				if in.n != 2 {
					t.Errorf("the command was decided %d times; want 2", in.n)
				}
			})
		})
	}
}

// Another process is faster again and again. The command has a place in the line
// of its own process, so that it is tried more often than WithMaxAttempts says.
func TestAnotherProcessIsFaster(t *testing.T) {
	for name, opts := range map[string][]urdr.Option{"default": nil, "two attempts": {urdr.WithMaxAttempts(2)}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				in := &intruder{apart: true}
				start := func(cell urdr.Cell, opts ...urdr.Option) *urdr.Command[Account, *testv1.OpenRequest] {
					accounts := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(cell, opts...), "account")
					rows := urdr.RowsBy(emptyAccounts(accounts), (*testv1.OpenRequest).GetEmail)
					return urdr.NewCommandWith(accounts, (*testv1.OpenRequest).GetAccountId, rows, func(a Account, ctx context.Context, cmd *testv1.OpenRequest, _ []*accountRow) ([]*testv1.AccountEvent, error) {
						return a.OpenAccount(ctx, cmd)
					})
				}
				another := start(open(nil).cell)
				place := start(open(func(c urdr.Cell) urdr.Cell { in.Cell = c; return in }).cell, opts...)
				const losses = 8
				in.send = func(n int) {
					if n <= losses {
						if _, err := another.Execute(ctx, openWith(fmt.Sprint("new", n), "", "ada")); err != nil {
							t.Error("another process:", err)
						}
					}
				}
				if _, err := place.Execute(ctx, openWith("a", "", "ada")); err != nil {
					t.Error(err)
				}
				in.sent.Wait()
				if in.n != losses+1 {
					t.Errorf("the command was decided %d times; want %d", in.n, losses+1)
				}
			})
		})
	}
}
