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
)

// storing returns a command that stores an event whatever the state and the list have.
func storing(a *accountStream, e *testv1.AccountEvent) *urdr.Command[Account, *testv1.WithdrawRequest] {
	return urdr.NewCommand(a, (*testv1.WithdrawRequest).GetAccountId, func(Account, context.Context, *testv1.WithdrawRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(e), nil
	})
}

type accountStream = urdr.Stream[Account, *testv1.AccountEvent]

// withState is a release whose state has a version, or none.
func withState(version string, row func(Account, string) *accountRow, sameAs ...string) listOf {
	return func(a *accountStream) *urdr.Index[*accountRow, string] {
		if version != "" {
			a.SnapshotEvery(2, version)
		}
		var opts []urdr.ListOption[*accountRow]
		if len(sameAs) > 0 {
			opts = append(opts, urdr.WithSameRowsAsState[*accountRow](sameAs...))
		}
		return byEmail(urdr.NewList(a, "empty", row, opts...))
	}
}

// overlooks takes an account that has got nothing but an email with a plus for
// one that is not empty.
func overlooks(a Account, id string) *accountRow {
	if strings.Contains(a.Email, "+") {
		return nil
	}
	return a.Empty(id)
}

// A release changes the state, and the rows stay the same. The one after it says
// nothing about the former state any more.
func TestDecidingWhileTheStateChanges(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		var outdated atomic.Int64
		start := func(list listOf) *limiter {
			return newLimiter(open(func(c urdr.Cell) urdr.Cell { return &meddler{Cell: c, outdated: &outdated} }).cell, list)
		}
		prepared := func(list listOf) *limiter {
			t.Helper()
			l := start(list)
			if err := ops.PrepareLists(ctx, l.app); err != nil {
				t.Fatal(err)
			}
			return l
		}
		undisturbed := func(email string, apps ...*limiter) {
			t.Helper()
			if n := openTogether(ctx, t, &outdated, email, apps...); n != 0 {
				t.Errorf("%s: %d decisions on outdated rows", email, n)
			}
			for i, l := range apps {
				if err := ops.CheckLists(ctx, l.app); err != nil {
					t.Errorf("%s: release %d: %v", email, i, err)
				}
			}
		}
		first, second, third := withState("1", Account.Empty), withState("2", Account.Empty, "1"), withState("2", Account.Empty)
		one := prepared(first)
		undisturbed("one", one)
		two := prepared(second)
		undisturbed("both", one, two)
		// Going back starts a process of the first release again.
		undisturbed("again", prepared(first), two)

		three := start(third)
		wantCode(t, ops.PrepareLists(ctx, three.app), connect.CodeFailedPrecondition)
		if err := ops.RetireLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		one = prepared(first)
		openTogether(ctx, t, &outdated, "back", one, two)
		if err := ops.RetireLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		undisturbed("next", two, prepared(third))
		undisturbed("return", prepared(second), three)
	})
}

// The state of the new release makes other rows than it says. No row of the former
// one changes, whatever process starts.
func TestTheRowsAreNotTheSame(t *testing.T) {
	for name, states := range map[string][2]string{"declared": {"1", "2"}, "first snapshots": {"", "1"}, "no more snapshots": {"1", ""}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				var sameAs []string
				if name == "declared" {
					sameAs = []string{"1"}
				}
				first, wrong, right := withState(states[0], Account.Empty), withState(states[1], overlooks, sameAs...), withState(states[1], Account.Empty, sameAs...)
				one := newLimiter(open(nil).cell, first)
				if err := ops.PrepareLists(ctx, one.app); err != nil {
					t.Fatal(err)
				}
				for i := range 40 {
					if _, err := one.open.Execute(ctx, openWith(fmt.Sprintf("%02d", i), "", fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := one.open.Execute(ctx, openWith("last", "", "ada+")); err != nil {
					t.Fatal(err)
				}
				touch := storing(one.accounts, testv1.AccountEvent_builder{Deposited: &testv1.Deposited{}}.Build())
				for i := range 2 {
					// The stream changes while its row is compared.
					m := &comparing{before: func() {
						if _, err := touch.Execute(ctx, withdrawReq("last", 0)); err != nil {
							t.Error(err)
						}
					}}
					two := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, wrong)
					openTwo := storing(two.accounts, testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: "bob+"}.Build()}.Build())
					err := ops.PrepareLists(ctx, two.app)
					if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), `"last"`) {
						t.Fatal("PrepareLists:", err)
					}
					if _, err := openTwo.Execute(ctx, withdrawReq(fmt.Sprint("two", i), 1)); err != nil {
						t.Error("a command that decides on no list:", err)
					}
				}
				if _, err := one.open.Execute(ctx, openWith("more", "", "ada+")); err != nil {
					t.Error("the former release:", err)
				}
				if err := ops.CheckLists(ctx, one.app); err != nil {
					t.Error("the rows of the former release:", err)
				}
				// The release that runs removes the rows of the refused one's commands.
				if err := ops.RetireLists(ctx, one.app); err != nil {
					t.Fatal(err)
				}
				if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, right).app); err != nil {
					t.Error("corrected:", err)
				}
			})
		})
	}
}

// No stored event shows the difference when the new release starts.
func TestTheRowsDifferLater(t *testing.T) {
	t.Run("declared", func(t *testing.T) {
		testDifferentLater(t, withState("1", Account.Empty), withState("2", overlooks, "1"), withState("2", Account.Empty, "1"))
	})
	t.Run("first snapshots", func(t *testing.T) {
		testDifferentLater(t, withState("", Account.Empty), withState("1", overlooks), withState("1", Account.Empty))
	})
}

func testDifferentLater(t *testing.T, first, second, corrected listOf) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		one, two := newLimiter(open(nil).cell, first), newLimiter(open(nil).cell, second)
		for _, l := range []*limiter{one, two} {
			if err := ops.PrepareLists(ctx, l.app); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := one.open.Execute(ctx, openWith("a", "", "ada+")); err != nil {
			t.Fatal(err)
		}
		if err := ops.CheckLists(ctx, one.app); err != nil {
			t.Error(err)
		}
		wantCode(t, ops.CheckLists(ctx, two.app), connect.CodeFailedPrecondition)
		if _, err := two.open.Execute(ctx, openWith("b", "", "bob+")); err != nil {
			t.Fatal(err)
		}
		wantCode(t, ops.CheckLists(ctx, one.app), connect.CodeFailedPrecondition)

		// The new release is stopped. Both releases lose the rows that it has made.
		if err := ops.RetireLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.RetireLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal("the former release:", err)
		}
		three := newLimiter(open(nil).cell, corrected)
		if err := ops.PrepareLists(ctx, three.app); err != nil {
			t.Fatal("corrected:", err)
		}
		for i, l := range []*limiter{one, three} {
			if err := ops.CheckLists(ctx, l.app); err != nil {
				t.Error(i, err)
			}
		}
	})
}

// The new release starts, is rolled back and starts again. Meanwhile the former one
// has stored what shows the difference, in a page that nobody looks at again.
func TestTheRowsDifferAtTheNextStart(t *testing.T) {
	t.Run("declared", func(t *testing.T) {
		testDifferentNextStart(t, withState("1", Account.Empty), withState("2", overlooks, "1"), withState("3", Account.Empty, "1", "2"))
	})
	t.Run("first snapshots", func(t *testing.T) {
		testDifferentNextStart(t, withState("", Account.Empty), withState("1", overlooks), withState("2", Account.Empty, "1"))
	})
}

// unchecked hides what the check of a page finds, which looks at one of many.
type unchecked struct{ urdr.Cell }

func (c unchecked) CheckRows(ctx context.Context, r *v.CheckRowsRequest) (*v.CheckRowsResponse, error) {
	out, err := c.Cell.CheckRows(ctx, r)
	if r.HasPage() && err == nil {
		out.SetDifferent(nil)
	}
	return out, err
}

func testDifferentNextStart(t *testing.T, first, second, corrected listOf) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		one := newLimiter(open(nil).cell, first)
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, second).app); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"b", "a"} { // It learns of the new release with the first one.
			if _, err := one.open.Execute(ctx, openWith(id, "", id+"da+")); err != nil {
				t.Fatal(err)
			}
		}
		for range 2 {
			var index *urdr.Index[*accountRow, string]
			two := newLimiter(open(func(c urdr.Cell) urdr.Cell { return unchecked{c} }).cell, func(a *accountStream) *urdr.Index[*accountRow, string] {
				index = second(a)
				return index
			})
			// A page does not wait for it, and does not hide it.
			if _, err := index.Page(ctx, "ada+", "", 10); err != nil {
				t.Error("page:", err)
			}
			err := ops.PrepareLists(ctx, two.app)
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "2 of the rows") {
				t.Fatal("PrepareLists:", err)
			}
		}
		if err := ops.CheckLists(ctx, one.app); err != nil {
			t.Error("the rows of the former release:", err)
		}
		// The corrected release has another state again, and names both.
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, corrected).app); err != nil {
			t.Error("corrected:", err)
		}
	})
}

// Nobody has said anything about a list that no command decides on. Its old rows
// do not keep a release with snapshots from starting.
func TestFirstSnapshotsOfAListWithoutARule(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		start := func(list listOf) *urdr.App {
			app := urdr.New(open(nil).cell)
			list(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
			return app
		}
		// Somebody will change the function without another version.
		app := urdr.New(open(nil).cell)
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		withState("", Account.emptyBefore)(accounts)
		store := storing(accounts, testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: "x"}.Build()}.Build())
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Execute(ctx, withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		if err := ops.PrepareLists(ctx, start(withState("1", Account.Empty))); err != nil {
			t.Error(err)
		}
	})
}

// A release that says nothing does not start beside the former one, which goes on.
func TestAnotherStateWithoutAWord(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		one := newLimiter(open(nil).cell, withState("1", Account.Empty))
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		two := newLimiter(open(nil).cell, withState("2", Account.Empty))
		for name, f := range map[string]func(context.Context, *urdr.App) error{"CheckEmission": ops.CheckEmission, "PrepareLists": ops.PrepareLists} {
			err := f(ctx, two.app)
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "WithSameRowsAsState") || !strings.Contains(err.Error(), "WithFormerList") {
				t.Errorf("%s: %v", name, err)
			}
		}
		if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, withState("1", Account.Empty)).app); err != nil {
			t.Error("another process of the former release:", err)
		}
		// Without a rule nobody waits for anything.
		app := urdr.New(open(nil).cell)
		withState("3", Account.Empty)(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Error("without a rule:", err)
		}
	})
}

// comparing lets a test do something between the read of a stream and the
// comparison of its row.
type comparing struct {
	urdr.Cell
	before func()
}

func (c *comparing) CheckRows(ctx context.Context, r *v.CheckRowsRequest) (*v.CheckRowsResponse, error) {
	if before := c.before; before != nil && len(r.GetRows()) > 0 {
		c.before = nil
		before()
	}
	return c.Cell.CheckRows(ctx, r)
}

// pages keeps the last request for a page.
type pages struct {
	urdr.Cell
	last *v.ListRowsRequest
}

func (p *pages) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	p.last = r
	return p.Cell.ListRows(ctx, r)
}

// Commands go on while the rows are compared, also those of a process that has not
// compared them. It leaves the rows of the former release outdated.
func TestCommandsWhileTheRowsAreCompared(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		asked := &pages{}
		one := newLimiter(open(func(c urdr.Cell) urdr.Cell { asked.Cell = c; return asked }).cell, withState("1", Account.Empty))
		must(nil, ops.PrepareLists(ctx, one.app))
		for _, id := range []string{"a", "b", "c"} {
			must(one.open.Execute(ctx, openWith(id, "", "ada")))
		}
		second := withState("2", Account.Empty, "1")
		job := newLimiter(open(nil).cell, second)
		must(job.deposit.Execute(ctx, depositReq("a", 5)))
		must(one.open.Execute(ctx, openWith("d", "", "ada"))) // "a" is not empty any more.
		wantCode(t, func() error { _, err := one.open.Execute(ctx, openWith("e", "", "ada")); return err }(), connect.CodeFailedPrecondition)
		must(job.deposit.Execute(ctx, depositReq("b", 5)))

		m := &comparing{before: func() { must(one.deposit.Execute(ctx, depositReq("c", 5))) }}
		two := newLimiter(open(func(c urdr.Cell) urdr.Cell { m.Cell = c; return m }).cell, second)
		must(nil, ops.PrepareLists(ctx, two.app))
		if m.before != nil {
			t.Error("no row was compared")
		}
		// The first command of a process makes the rows of both. It does not take the
		// mark of "b" away, which only a repair does.
		first := newLimiter(open(nil).cell, second)
		must(first.deposit.Execute(ctx, depositReq("c", 5)))
		if out, err := asked.Cell.ListRows(ctx, asked.last); err != nil || len(out.GetOutdated()) != 1 || out.GetOutdated()[0].GetStreamId() != "b" {
			t.Error("the rows of the former release:", out, err)
		}
		must(two.open.Execute(ctx, openWith("f", "", "ada")))
		must(one.open.Execute(ctx, openWith("g", "", "ada")))
		for i, l := range []*limiter{one, two, job} {
			if _, err := l.open.Execute(ctx, openWith("h", "", "ada")); connect.CodeOf(err) != connect.CodeFailedPrecondition || err == nil {
				t.Error(i, err)
			}
			must(nil, ops.CheckLists(ctx, l.app))
		}
	})
}

// histories counts the reads of all events of a stream.
type histories struct {
	urdr.Cell
	whole atomic.Int64
}

func (h *histories) ReadStreamPage(ctx context.Context, r *v.ReadStreamPageRequest) (*v.ReadStreamPageResponse, error) {
	h.whole.Add(1)
	return h.Cell.ReadStreamPage(ctx, r)
}

// A new kind of event costs a longer read only for the streams that have it. Two
// processes take turns, so that the snapshots tell it, too.
func TestAnEventThatTheFormerReleaseMisses(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		one := newLimiter(open(func(c urdr.Cell) urdr.Cell { return earlier{c} }).cell, withState("1", Account.Empty))
		must(nil, ops.PrepareLists(ctx, one.app))
		h := &histories{}
		start := func() (*limiter, *urdr.Command[Account, *testv1.WithdrawRequest]) {
			var now *accountStream
			l := newLimiter(open(func(c urdr.Cell) urdr.Cell { h.Cell = c; return h }).cell, func(a *accountStream) *urdr.Index[*accountRow, string] {
				now = a
				return withState("2", Account.Empty, "1")(a)
			})
			withdraw := urdr.NewCommand(now, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
			must(nil, ops.PrepareLists(ctx, l.app))
			return l, withdraw
		}
		a, withdraw := start()
		b, _ := start()
		must(a.open.Execute(ctx, openWith("a", "", "ada")))
		for range 5 {
			must(a.deposit.Execute(ctx, depositReq("a", 1)))
			must(b.deposit.Execute(ctx, depositReq("a", 1)))
		}
		c, _ := start()
		h.whole.Store(0)
		must(c.deposit.Execute(ctx, depositReq("a", 1)))
		must(a.deposit.Execute(ctx, depositReq("a", 1)))
		if n := h.whole.Load(); n != 0 {
			t.Errorf("%d reads of the whole stream without the new event", n)
		}
		must(withdraw.Execute(ctx, withdrawReq("a", 12))) // The former release sees 12 there.
		d, _ := start()
		h.whole.Store(0)
		must(d.open.Execute(ctx, openWith("b", "", "ada")))
		if n := h.whole.Load(); n != 0 {
			t.Errorf("%d reads of the whole of another stream", n)
		}
		must(d.deposit.Execute(ctx, depositReq("a", 1)))
		if h.whole.Load() == 0 {
			t.Error("the snapshot does not tell of the new event")
		}
		must(nil, ops.CheckLists(ctx, d.app))
	})
}

// The former release comes back and retires the version of the one that runs.
func TestAReturnedReleaseRetiresTheList(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		with := func(a *accountStream) *urdr.Index[*accountRow, string] {
			former := urdr.NewList(a, "empty", Account.emptyBefore)
			byEmail(former)
			return byEmail(urdr.NewList(a, "empty", Account.Empty, urdr.WithListVersion[*accountRow]("2"), urdr.WithFormerList(former)))
		}
		two := newLimiter(open(nil).cell, with)
		if err := ops.PrepareLists(ctx, two.app); err != nil {
			t.Fatal(err)
		}
		if _, err := two.open.Execute(ctx, openWith("a", "", "ada")); err != nil {
			t.Fatal(err)
		}
		one := newLimiter(open(nil).cell, firstRelease)
		if err := ops.PrepareLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.RetireLists(ctx, one.app); err != nil {
			t.Fatal(err)
		}
		if _, err := two.open.Execute(ctx, openWith("b", "", "ada")); err != nil {
			t.Error("both releases make the version that is there:", err)
		}
	})
}

// unused records no use of a list.
type unused struct{ urdr.Cell }

func (unused) RetireLists(context.Context, *v.RetireListsRequest) (*v.RetireListsResponse, error) {
	return &v.RetireListsResponse{}, nil
}

// A process that only sends commands gets a rule. The Cell learns it, so that
// another release does not start beside it.
func TestACommandRecordsItsRule(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		app := urdr.New(open(nil).cell)
		firstRelease(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		if _, err := newLimiter(open(func(c urdr.Cell) urdr.Cell { return unused{c} }).cell, firstRelease).open.Execute(ctx, openWith("a", "", "ada")); err != nil {
			t.Fatal(err)
		}
		wantCode(t, ops.PrepareLists(ctx, newLimiter(open(nil).cell, withoutFormer).app), connect.CodeFailedPrecondition)
	})
}

// Two releases get a rule at the same moment, while an operation runs that one of
// them has to wait for. That one sends commands without a preparation.
func TestARefusedCommandRecordsNoRuleDuringAnOperation(t *testing.T) {
	ctx := awaitCtx(t)
	_, another := testStore(t)
	c := another()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	other := func(app *urdr.App, upcast string) *accountStream {
		o := urdr.NewStream[Account, *testv1.AccountEvent](app, "other")
		if upcast != "" {
			o.Upcast(upcast, func(e *testv1.AccountEvent) *testv1.AccountEvent { return e })
		}
		return o
	}
	for _, l := range []listOf{firstRelease, withoutFormer} {
		app := urdr.New(another())
		l(urdr.NewStream[Account, *testv1.AccountEvent](app, "account"))
		o := other(app, "")
		if err := ops.PrepareLists(ctx, app); err != nil {
			t.Fatal(err)
		}
		_, _ = urdr.NewCommand(o, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount).Execute(ctx, openWith("o", "", "o"))
	}
	next := urdr.New(another())
	other(next, "2")
	if _, err := ops.BeginEmissionChange(ctx, next, "op"); err != nil {
		t.Fatal(err)
	}
	m := &during{Cell: another(), do: func() {
		if err := ops.PrepareLists(ctx, newLimiter(another(), firstRelease).app); err != nil {
			t.Error("first:", err)
		}
	}}
	two := newLimiter(m, withoutFormer)
	urdr.NewStream[Account, *testv1.AccountEvent](two.app, "third") // It needs the end of the operation.
	// Its rows are there, so the Cell checks a decision as always.
	if _, err := two.open.Execute(ctx, openWith("b", "", "ada")); err != nil {
		t.Error(err)
	}
	if err := two.app.Close(); err != nil { // It has recorded what it uses.
		t.Fatal(err)
	}
	if err := ops.PrepareLists(ctx, newLimiter(another(), firstRelease).app); err != nil {
		t.Error("the refused release has left something:", err)
	}
}

// swapped declares a release that has an event which nobody else knows, and lacks
// another one.
type swapped struct{ urdr.Cell }

func (c swapped) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	r = proto.CloneOf(r)
	for _, l := range r.GetDeclared().GetLists() {
		l.GetCases()[len(l.GetCases())-1] = 99
	}
	return c.Cell.ExtendEmission(ctx, r)
}

func TestEachReleaseHasAnEventOfItsOwn(t *testing.T) {
	// Without snapshots the state has no version. With them both have the same.
	for name, every := range map[string]uint64{"events": 0, "snapshots": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				release := func(opts ...urdr.ListOption[*accountRow]) listOf {
					return func(a *accountStream) *urdr.Index[*accountRow, string] {
						a.SnapshotEvery(every, "1")
						return byEmail(urdr.NewList(a, "empty", Account.Empty, opts...))
					}
				}
				if err := ops.PrepareLists(ctx, newLimiter(open(func(c urdr.Cell) urdr.Cell { return swapped{c} }).cell, release(otherVersion)).app); err != nil {
					t.Fatal(err)
				}
				err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, release()).app)
				if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "lacks an event") || strings.Contains(err.Error(), "WithSameRowsAsState") {
					t.Error(err)
				}
			})
		})
	}
}

// A page has all commands also while many rows differ, which stay outdated.
func TestAPageWithManyDifferentRows(t *testing.T) {
	ctx := awaitCtx(t)
	_, another := testStore(t)
	c := another()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	one := newLimiter(c, withState("1", Account.Empty))
	if err := ops.PrepareLists(ctx, one.app); err != nil {
		t.Fatal(err)
	}
	var index *urdr.Index[*accountRow, string]
	two := newLimiter(another(), func(a *accountStream) *urdr.Index[*accountRow, string] {
		index = withState("2", func(a Account, id string) *accountRow { return a.Row(id + "!") }, "1")(a)
		return index
	})
	if err := ops.PrepareLists(ctx, two.app); err != nil {
		t.Fatal(err)
	}
	const n = 2*cellatomic.MaxOutdated + 5
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < n; i += 8 {
				if _, err := one.open.Execute(ctx, openWith(fmt.Sprintf("%04d", i), "", fmt.Sprint(i))); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	for _, i := range []int{0, cellatomic.MaxOutdated, n - 1} {
		page, err := index.Page(ctx, fmt.Sprint(i), "", 10)
		if err != nil || len(page.Items) != 1 {
			t.Error(i, len(page.Items), err)
		}
	}
}

// faulty answers one call of each kind with Unavailable, once it is told to.
type faulty struct {
	urdr.Cell
	contract, rows atomic.Bool
}

func (f *faulty) ReadEmission(ctx context.Context, r *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error) {
	if f.contract.CompareAndSwap(true, false) {
		return nil, connect.Errorf(connect.CodeUnavailable, "busy")
	}
	return f.Cell.ReadEmission(ctx, r)
}

func (f *faulty) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	if f.rows.CompareAndSwap(true, false) {
		return nil, connect.Errorf(connect.CodeUnavailable, "busy")
	}
	return f.Cell.ListRows(ctx, r)
}

func TestABusyCellWhileTheStateChanges(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		second := withState("2", Account.Empty, "1")
		for _, l := range []listOf{withState("1", Account.Empty), second} {
			if err := ops.PrepareLists(ctx, newLimiter(open(nil).cell, l).app); err != nil {
				t.Fatal(err)
			}
		}
		f := &faulty{}
		f.contract.Store(true)
		l := newLimiter(open(func(c urdr.Cell) urdr.Cell { f.Cell = c; return f }).cell, second)
		// The first call of the process is a command. It may fail, but not panic.
		if _, err := l.deposit.Execute(ctx, depositReq("a", 1)); err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
			t.Error(err)
		}
		f.rows.Store(true)
		if err := ops.PrepareLists(ctx, l.app); err != nil {
			t.Error("the start ends with one busy answer:", err)
		}
		if f.rows.Load() || f.contract.Load() {
			t.Error("nothing was busy")
		}
	})
}

// The function panics for a stream that the former release makes a row of. The
// rows are not the same, so the release does not serve, whenever it finds that.
func TestTheRowsOfTheNewStatePanic(t *testing.T) {
	for _, later := range []bool{false, true} {
		t.Run(fmt.Sprint("later=", later), func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				one := newLimiter(open(nil).cell, withState("1", Account.Empty))
				if err := ops.PrepareLists(ctx, one.app); err != nil {
					t.Fatal(err)
				}
				start := func() error {
					return ops.PrepareLists(ctx, newLimiter(open(nil).cell, withState("2", func(a Account, id string) *accountRow {
						if a.Email != "" {
							panic("an email")
						}
						return a.Empty(id)
					}, "1")).app)
				}
				if later {
					if err := start(); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := one.open.Execute(ctx, openWith("a", "", "ada")); err != nil {
					t.Fatal(err)
				}
				wantCode(t, start(), connect.CodeInternal)
			})
		})
	}
}

// storer counts the calls that store rows without events.
type storer struct {
	urdr.Cell
	calls atomic.Int64
}

func (s *storer) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	s.calls.Add(1)
	return s.Cell.StoreRows(ctx, r)
}

// A process of the former release has not seen the new one yet. Its first command
// changes no row, and still says so for the rows that both releases decide on.
// Otherwise the new release would have to make all its own rows first.
func TestTheFirstCommandBesideANewRelease(t *testing.T) {
	type T = *testv1.TransferRequest
	money := func() []*testv1.AccountEvent {
		return urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	}
	for name, command := range map[string]func(l *limiter) func(ctx context.Context) error{
		"one stream": func(l *limiter) func(ctx context.Context) error {
			return func(ctx context.Context) error {
				_, err := l.deposit.Execute(ctx, depositReq("a", 1))
				return err
			}
		},
		"two streams": func(l *limiter) func(ctx context.Context) error {
			both := urdr.NewCommand2(l.accounts, T.GetFromId, l.accounts, T.GetToId, func(urdr.Both[Account, Account], context.Context, T) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				return money(), money(), nil
			})
			return func(ctx context.Context) error {
				_, err := both.Execute(ctx, testv1.TransferRequest_builder{FromId: "a", ToId: "b"}.Build())
				return err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				ctx := awaitCtx(t)
				one := newLimiter(open(nil).cell, withState("1", Account.Empty))
				run := command(one)
				if err := ops.PrepareLists(ctx, one.app); err != nil {
					t.Fatal(err)
				}
				for _, id := range []string{"a", "b"} {
					if _, err := one.open.Execute(ctx, openWith(id, "", "ada")); err != nil {
						t.Fatal(err)
					}
					if _, err := one.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
						t.Fatal(err)
					}
				}
				stored := new(storer)
				two := newLimiter(open(func(c urdr.Cell) urdr.Cell { stored.Cell = c; return stored }).cell, withState("2", Account.Empty, "1"))
				if err := ops.PrepareLists(ctx, two.app); err != nil {
					t.Fatal(err)
				}
				if err := run(ctx); err != nil {
					t.Fatal(err)
				}
				stored.calls.Store(0)
				if _, err := two.open.Execute(ctx, openWith("c", "", "ada")); err != nil {
					t.Fatal(err)
				}
				if n := stored.calls.Load(); n != 0 {
					t.Errorf("the new release stored rows %d times before it decided", n)
				}
			})
		})
	}
}
