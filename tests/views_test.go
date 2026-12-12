package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func projectAccountView(id string, s Account) *testv1.AccountView {
	// Returning nil deletes the view row (e.g. when an account is not active / zero balance).
	if !s.Open || s.Balance <= 0 {
		return nil
	}
	return testv1.AccountView_builder{
		AccountId: id,
		Email:     s.Email,
		Balance:   s.Balance,
		Active:    s.Balance >= 100,
	}.Build()
}

func TestStreamViewMaterializesInlineAndDeletesOnNil(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	sv := urdr.NewStreamView(f.app, f.accounts, "account_summary", projectAccountView)
	f.migrate(t)

	// Open with balance 0 -> derive returns nil -> no row.
	if _, err := f.open.Execute(ctx, openReq("1", "alice@example.com")); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := sv.Get(ctx, "1"); err != nil || ok {
		t.Fatalf("Get after open (balance 0) = %v, %v, %v; want not found", got, ok, err)
	}

	// Deposit 150 -> materialized synchronously in the same transaction (no Run/Settle).
	if _, err := f.deposit.Execute(ctx, depositReq("1", 150)); err != nil {
		t.Fatal(err)
	}
	got, ok, err := sv.Get(ctx, "1")
	if err != nil || !ok {
		t.Fatalf("Get after deposit = %v, %v, %v; want found", got, ok, err)
	}
	if got.GetAccountId() != "1" || got.GetEmail() != "alice@example.com" || got.GetBalance() != 150 || !got.GetActive() {
		t.Errorf("AccountView = %v, want id=1 email=alice@example.com balance=150 active=true", got)
	}

	// Withdraw back to 0 -> derive returns nil -> row deleted atomically.
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 150)); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := sv.Get(ctx, "1"); err != nil || ok {
		t.Fatalf("Get after full withdrawal = %v, %v, %v; want deleted", got, ok, err)
	}
}

func TestStreamViewSecondaryIndexesFilteringAndKeysetPagination(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	emailIdx := urdr.StringIndex("email", (*testv1.AccountView).GetEmail)
	balanceIdx := urdr.IntIndex("balance", (*testv1.AccountView).GetBalance)
	activeIdx := urdr.BoolIndex("active", (*testv1.AccountView).GetActive)
	unregisteredIdx := urdr.StringIndex("missing", (*testv1.AccountView).GetEmail)

	sv := urdr.NewStreamView(f.app, f.accounts, "account_directory", projectAccountView,
		urdr.WithIndexes[*testv1.AccountView](emailIdx, balanceIdx, activeIdx),
	)
	f.migrate(t)

	seed := []struct {
		id      string
		email   string
		balance int64
	}{
		{"a1", "carol@example.com", 100},
		{"a2", "alice@example.com", 50},
		{"a3", "bob@example.com", 100},
		{"a4", "dave@example.com", 300},
		{"a5", "eve@example.com", 200},
		{"a6", "frank@example.com", 75},
	}
	for _, s := range seed {
		if _, err := f.open.Execute(ctx, openReq(s.id, s.email)); err != nil {
			t.Fatal(err)
		}
		if _, err := f.deposit.Execute(ctx, depositReq(s.id, s.balance)); err != nil {
			t.Fatal(err)
		}
	}

	collectIDs := func(opts ...urdr.ListOption) []string {
		t.Helper()
		var ids []string
		tok := ""
		for {
			callOpts := slices.Clone(opts)
			if tok != "" {
				callOpts = append(callOpts, urdr.PageToken(tok))
			}
			page, err := sv.List(ctx, callOpts...)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			for _, item := range page.Items {
				ids = append(ids, item.GetAccountId())
			}
			if page.Next == "" {
				break
			}
			tok = page.Next
		}
		return ids
	}

	// Primary key pagination ascending and descending.
	if got, want := collectIDs(urdr.PageSize(2)), []string{"a1", "a2", "a3", "a4", "a5", "a6"}; !slices.Equal(got, want) {
		t.Errorf("PK asc = %v, want %v", got, want)
	}
	if got, want := collectIDs(urdr.Desc(), urdr.PageSize(2)), []string{"a6", "a5", "a4", "a3", "a2", "a1"}; !slices.Equal(got, want) {
		t.Errorf("PK desc = %v, want %v", got, want)
	}

	// StringIndex equality and range ordering.
	if got, want := collectIDs(emailIdx.Eq("carol@example.com")), []string{"a1"}; !slices.Equal(got, want) {
		t.Errorf("email Eq = %v, want %v", got, want)
	}
	if got, want := collectIDs(emailIdx.Gte("bob@example.com"), emailIdx.Lt("eve@example.com"), emailIdx.Asc(), urdr.PageSize(2)), []string{"a3", "a1", "a4"}; !slices.Equal(got, want) {
		t.Errorf("email [bob, eve) asc = %v, want %v", got, want)
	}

	// IntIndex descending with tied balances (a1=100, a3=100) paginated 2 per page.
	if got, want := collectIDs(balanceIdx.Desc(), urdr.PageSize(2)), []string{"a4", "a5", "a3", "a1", "a6", "a2"}; !slices.Equal(got, want) {
		t.Errorf("balance desc paginated = %v, want %v", got, want)
	}
	if got, want := collectIDs(balanceIdx.Gte(100), balanceIdx.Lte(200), balanceIdx.Asc(), urdr.PageSize(2)), []string{"a1", "a3", "a5"}; !slices.Equal(got, want) {
		t.Errorf("balance [100, 200] asc = %v, want %v", got, want)
	}
	if got, want := collectIDs(balanceIdx.Gt(75), balanceIdx.Lt(300), balanceIdx.Asc()), []string{"a1", "a3", "a5"}; !slices.Equal(got, want) {
		t.Errorf("balance (75, 300) asc = %v, want %v", got, want)
	}

	// BoolIndex equality.
	if got, want := collectIDs(activeIdx.Eq(true)), []string{"a1", "a3", "a4", "a5"}; !slices.Equal(got, want) {
		t.Errorf("active=true = %v, want %v", got, want)
	}
	if got, want := collectIDs(activeIdx.Eq(false)), []string{"a2", "a6"}; !slices.Equal(got, want) {
		t.Errorf("active=false = %v, want %v", got, want)
	}

	// Invalid query arguments fail with InvalidArgument.
	_, err := sv.List(ctx, urdr.PageSize(-1))
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = sv.List(ctx, urdr.PageToken("!!!not-valid-base64!!!"))
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = sv.List(ctx, unregisteredIdx.Asc())
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestStreamViewRebuildRecomputesFromEvents(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	balanceIdx := urdr.IntIndex("balance", (*testv1.AccountView).GetBalance)
	sv := urdr.NewStreamView(f.app, f.accounts, "account_rebuild", projectAccountView,
		urdr.WithIndexes[*testv1.AccountView](balanceIdx),
	)
	f.migrate(t)

	for _, s := range []struct {
		id     string
		email  string
		amount int64
	}{
		{"1", "a@example.com", 120},
		{"2", "b@example.com", 50},
		{"3", "c@example.com", 0},
	} {
		if _, err := f.open.Execute(ctx, openReq(s.id, s.email)); err != nil {
			t.Fatal(err)
		}
		if s.amount > 0 {
			if _, err := f.deposit.Execute(ctx, depositReq(s.id, s.amount)); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Wipe the backing view table directly to simulate stale/empty read model.
	if _, err := f.db.Exec(ctx, `DELETE FROM urdr_view_account_rebuild_v1`); err != nil {
		t.Fatal(err)
	}
	if page, err := sv.List(ctx); err != nil || len(page.Items) != 0 {
		t.Fatalf("List after wipe = %v, %v; want empty", page.Items, err)
	}

	if err := sv.Rebuild(ctx); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	page, err := sv.List(ctx, balanceIdx.Desc())
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.Items[0].GetAccountId() != "1" || page.Items[0].GetBalance() != 120 ||
		page.Items[1].GetAccountId() != "2" || page.Items[1].GetBalance() != 50 {
		t.Errorf("rebuilt items = %v, want [1:120, 2:50]", page.Items)
	}
	if _, ok, err := sv.Get(ctx, "3"); err != nil || ok {
		t.Errorf("Get(3) = %v, %v; want absent after rebuild", ok, err)
	}
}

func emailDomain(email string) string {
	if _, d, ok := strings.Cut(email, "@"); ok {
		return d
	}
	return "unknown"
}

func TestInlineViewPutAfterMissingUpdateIfExists(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	totals := urdr.NewView[*testv1.DomainTotalsView](f.app, "totals")
	urdr.ProjectEvent(totals, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent], ev *testv1.Opened) error {
			domain := emailDomain(ev.GetEmail())
			w.UpdateIfExists(domain, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				t.Error("unexpected update of a missing row")
				return cur
			})
			w.Put(domain, testv1.DomainTotalsView_builder{Domain: domain, AccountCount: 1}.Build())
			return nil
		})
	f.migrate(t)

	if _, err := f.open.Execute(ctx, openReq("1", "alice@acme.com")); err != nil {
		t.Fatalf("%v, cause %v", err, errors.Unwrap(err))
	}
	got, ok, err := totals.Get(ctx, "acme.com")
	if err != nil || !ok || got.GetAccountCount() != 1 {
		t.Fatalf("Get(acme.com) = %v, %v, %v, want one account", got, ok, err)
	}
}

func TestInlineViewProjectAndViewTxCoalescing(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	balIdx := urdr.IntIndex("total_balance", (*testv1.DomainTotalsView).GetTotalBalance)
	totals := urdr.NewView(f.app, "inline_totals",
		urdr.InlineMode[*testv1.DomainTotalsView](),
		urdr.WithIndexes[*testv1.DomainTotalsView](balIdx),
	)

	// ProjectEvent on Opened creates/increments the account's row, while Project
	// on Deposited/Withdrawn updates and deletes when balance hits 0.
	urdr.ProjectEvent(totals, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent], ev *testv1.Opened) error {
			dom := emailDomain(ev.GetEmail())
			w.Update(dom, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       dom,
					TotalBalance: cur.GetTotalBalance(),
					AccountCount: cur.GetAccountCount() + 1,
				}.Build()
			})
			// UpdateIfExists on a nonexistent key must be a no-op.
			w.UpdateIfExists("nonexistent.invalid", func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       "nonexistent.invalid",
					AccountCount: cur.GetAccountCount() + 99,
				}.Build()
			})
			return nil
		})
	urdr.Project(totals, f.accounts, func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent]) error {
		switch e.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case, testv1.AccountEvent_MoneyIn_case:
		case testv1.AccountEvent_Deposited_case:
			amt := e.Event.GetDeposited().GetAmount()
			w.UpdateIfExists("acme.com", func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       cur.GetDomain(),
					TotalBalance: cur.GetTotalBalance() + amt,
					AccountCount: cur.GetAccountCount(),
				}.Build()
			})
		case testv1.AccountEvent_Withdrawn_case:
			amt := e.Event.GetWithdrawn().GetAmount()
			w.UpdateIfExists("acme.com", func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				next := cur.GetTotalBalance() - amt
				if next <= 0 {
					return nil
				}
				return testv1.DomainTotalsView_builder{
					Domain:       cur.GetDomain(),
					TotalBalance: next,
					AccountCount: cur.GetAccountCount(),
				}.Build()
			})
		}
		return nil
	})

	// Multi-event command touching both streams in one transaction exercises ViewTx coalescing.
	move := newTransfer(f)
	f.migrate(t)

	if _, err := f.open.Execute(ctx, openReq("1", "alice@acme.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, openReq("2", "bob@acme.com")); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := totals.Get(ctx, "nonexistent.invalid"); err != nil || ok {
		t.Fatalf("UpdateIfExists on missing key created row: ok=%v err=%v", ok, err)
	}

	if _, err := f.deposit.Execute(ctx, depositReq("1", 100)); err != nil {
		t.Fatal(err)
	}
	// Transfer 40 from 1 to 2: withdraws 40 and deposits 40 in one batch -> coalesced net 0 change.
	if _, err := move.Execute(ctx, transferReq("1", "2", 40)); err != nil {
		t.Fatal(err)
	}
	got, ok, err := totals.Get(ctx, "acme.com")
	if err != nil || !ok {
		t.Fatalf("Get(acme.com) = %v, %v, %v", got, ok, err)
	}
	if got.GetAccountCount() != 2 || got.GetTotalBalance() != 100 {
		t.Errorf("acme.com = %v, want count=2 total=100", got)
	}

	// Rebuild inline view after wiping table.
	if _, err := f.db.Exec(ctx, `DELETE FROM urdr_view_inline_totals_v1`); err != nil {
		t.Fatal(err)
	}
	if err := totals.Rebuild(ctx); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	got, ok, err = totals.Get(ctx, "acme.com")
	if err != nil || !ok || got.GetAccountCount() != 2 || got.GetTotalBalance() != 100 {
		t.Errorf("after Rebuild: acme.com = %v, %v, %v; want count=2 total=100", got, ok, err)
	}

	// Withdraw total down to 0 -> returning nil deletes the row.
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 60)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.withdraw.Execute(ctx, withdrawReq("2", 40)); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := totals.Get(ctx, "acme.com"); err != nil || ok {
		t.Errorf("after withdrawing to 0: acme.com = %v, %v, %v; want deleted", got, ok, err)
	}
}

func TestBackgroundViewAfterTokenBatchCoalescingAndAwaitQuery(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)

	balIdx := urdr.IntIndex("total_balance", (*testv1.DomainTotalsView).GetTotalBalance)
	totals := urdr.NewView(f.app, "bg_totals",
		urdr.BackgroundMode[*testv1.DomainTotalsView](),
		urdr.WithViewWorkers[*testv1.DomainTotalsView](2),
		urdr.WithIndexes[*testv1.DomainTotalsView](balIdx),
	)
	urdr.Project(totals, f.accounts, func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent]) error {
		key := e.ID
		switch e.Event.WhichEvent() {
		case testv1.AccountEvent_MoneyIn_case:
		case testv1.AccountEvent_Opened_case:
			w.Put(key, testv1.DomainTotalsView_builder{
				Domain:       key,
				AccountCount: 1,
			}.Build())
		case testv1.AccountEvent_Deposited_case:
			amt := e.Event.GetDeposited().GetAmount()
			w.Update(key, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       key,
					TotalBalance: cur.GetTotalBalance() + amt,
					AccountCount: max(cur.GetAccountCount(), 1),
				}.Build()
			})
		case testv1.AccountEvent_Withdrawn_case:
			amt := e.Event.GetWithdrawn().GetAmount()
			w.UpdateIfExists(key, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				next := cur.GetTotalBalance() - amt
				if next <= 0 {
					return nil
				}
				return testv1.DomainTotalsView_builder{
					Domain:       key,
					TotalBalance: next,
					AccountCount: cur.GetAccountCount(),
				}.Build()
			})
		}
		return nil
	})
	f.migrate(t)

	// Write multiple events on the same stream BEFORE Run starts so they are
	// prefetched and coalesced together in a single ViewTx batch.
	if _, err := f.open.Execute(ctx, openReq("batch-1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("batch-1", 40)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("batch-1", 60)); err != nil {
		t.Fatal(err)
	}
	lastBatch, err := f.withdraw.Execute(ctx, withdrawReq("batch-1", 25))
	if err != nil {
		t.Fatal(err)
	}

	// Register an AwaitQuery backed by the background *urdr.View (implements urdr.Awaiter).
	queryBalance := testv1.NewAccountServiceListLedgerQuery(totals, func(ctx context.Context, req *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
		v, ok, err := totals.Get(ctx, req.GetAccountId())
		if err != nil {
			return nil, err
		}
		var amounts []int64
		if ok {
			amounts = []int64{v.GetTotalBalance()}
		}
		return testv1.ListLedgerResponse_builder{Amounts: amounts}.Build(), nil
	})

	urdrtest.Run(t, f.app)

	many, err := totals.GetMany(ctx, []string{"batch-1", "missing", "batch-1"}, urdr.After(lastBatch.Token))
	if err != nil || len(many) != 1 || many["batch-1"].GetTotalBalance() != 75 {
		t.Fatalf("GetMany After: %v %v", many, err)
	}
	if _, err := totals.GetMany(ctx, nil, urdr.After("invalid-token")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty batch ignored invalid barrier: %v", err)
	}
	// Read-your-writes via View.Get(..., urdr.After(token)).
	got, ok, err := totals.Get(ctx, "batch-1", urdr.After(lastBatch.Token))
	if err != nil || !ok {
		t.Fatalf("Get with After = %v, %v, %v; want found", got, ok, err)
	}
	if got.GetTotalBalance() != 75 || got.GetAccountCount() != 1 {
		t.Errorf("batch-1 = %v, want total=75 count=1", got)
	}

	// Write another stream while running and test View.List(..., urdr.AfterToken(token))
	// and urdr.AwaitQuery.
	if _, err := f.open.Execute(ctx, openReq("live-2", "b@example.com")); err != nil {
		t.Fatal(err)
	}
	liveRes, err := f.deposit.Execute(ctx, depositReq("live-2", 200))
	if err != nil {
		t.Fatal(err)
	}

	page, err := totals.List(ctx, urdr.AfterToken(liveRes.Token), balIdx.Desc())
	if err != nil {
		t.Fatalf("List with AfterToken: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].GetDomain() != "live-2" || page.Items[0].GetTotalBalance() != 200 ||
		page.Items[1].GetDomain() != "batch-1" || page.Items[1].GetTotalBalance() != 75 {
		t.Errorf("List desc = %v, want [live-2:200, batch-1:75]", page.Items)
	}

	// Read-your-writes through urdr.AwaitQuery using *urdr.View as Awaiter.
	moreRes, err := f.deposit.Execute(ctx, depositReq("live-2", 50))
	if err != nil {
		t.Fatal(err)
	}
	qResp, err := queryBalance(ctx, listLedgerReq("live-2", moreRes.Token, "", 0))
	if err != nil {
		t.Fatalf("AwaitQuery on View: %v", err)
	}
	if want := []int64{250}; !slices.Equal(qResp.GetAmounts(), want) {
		t.Errorf("AwaitQuery amounts = %v, want %v", qResp.GetAmounts(), want)
	}
}

func TestBackgroundViewBlueGreenVersionUpgrade(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)

	balIdx := urdr.IntIndex("total_balance", (*testv1.DomainTotalsView).GetTotalBalance)

	// --- v1: tracks balances in whole dollars ---
	app1 := urdr.New(f.another())
	acc1 := urdr.NewStream[Account, *testv1.AccountEvent](app1, "account")
	view1 := urdr.NewView(app1, "account_totals",
		urdr.BackgroundMode[*testv1.DomainTotalsView](),
		urdr.WithViewVersion[*testv1.DomainTotalsView](1),
		urdr.WithViewWorkers[*testv1.DomainTotalsView](2),
		urdr.WithIndexes[*testv1.DomainTotalsView](balIdx),
	)
	urdr.ProjectEvent(view1, acc1, (*testv1.AccountEvent).GetDeposited,
		func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent], ev *testv1.Deposited) error {
			w.Update(e.ID, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       e.ID,
					TotalBalance: cur.GetTotalBalance() + ev.GetAmount(),
					AccountCount: cur.GetAccountCount() + 1,
				}.Build()
			})
			return nil
		})
	if err := app1.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	runCtx1, stop1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() {
		app1.Run(runCtx1)
		close(done1)
	}()
	t.Cleanup(func() {
		stop1()
		<-done1
	})

	if _, err := f.deposit.Execute(ctx, depositReq("acct-1", 5)); err != nil {
		t.Fatal(err)
	}
	res2, err := f.deposit.Execute(ctx, depositReq("acct-1", 7))
	if err != nil {
		t.Fatal(err)
	}
	v1Got, ok, err := view1.Get(ctx, "acct-1", urdr.After(res2.Token))
	if err != nil || !ok || v1Got.GetTotalBalance() != 12 {
		t.Fatalf("v1 Get = %v, %v, %v; want total=12", v1Got, ok, err)
	}

	// --- v2: blue-green upgrade switching totals to cents (amount * 100) ---
	v2Started := make(chan struct{})
	v2Release := make(chan struct{})
	var v2Entered atomic.Bool

	app2 := urdr.New(f.another())
	acc2 := urdr.NewStream[Account, *testv1.AccountEvent](app2, "account")
	view2 := urdr.NewView(app2, "account_totals",
		urdr.BackgroundMode[*testv1.DomainTotalsView](),
		urdr.WithViewVersion[*testv1.DomainTotalsView](2),
		urdr.WithViewWorkers[*testv1.DomainTotalsView](2),
		urdr.WithIndexes[*testv1.DomainTotalsView](balIdx),
	)
	urdr.ProjectEvent(view2, acc2, (*testv1.AccountEvent).GetDeposited,
		func(hctx context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent], ev *testv1.Deposited) error {
			if v2Entered.CompareAndSwap(false, true) {
				close(v2Started)
			}
			select {
			case <-v2Release:
			case <-hctx.Done():
				return hctx.Err()
			}
			w.Update(e.ID, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{
					Domain:       e.ID,
					TotalBalance: cur.GetTotalBalance() + ev.GetAmount()*100,
					AccountCount: cur.GetAccountCount() + 1,
				}.Build()
			})
			return nil
		})
	if err := app2.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// Before v2 catches up, active_version is still 1 so readers see v1 without downtime.
	if got, ok, err := view2.Get(ctx, "acct-1"); err != nil || !ok || got.GetTotalBalance() != 12 {
		t.Fatalf("view2.Get before backfill = %v, %v, %v; want v1 total=12", got, ok, err)
	}

	urdrtest.Run(t, app2)
	select {
	case <-v2Started:
	case <-ctx.Done():
		t.Fatal("v2 backfill did not start")
	}

	// While v2 backfill is in flight, readers continue to be served by v1.
	if got, ok, err := view1.Get(ctx, "acct-1"); err != nil || !ok || got.GetTotalBalance() != 12 {
		t.Errorf("view1.Get during v2 backfill = %v, %v, %v; want v1 total=12", got, ok, err)
	}
	if got, ok, err := view2.Get(ctx, "acct-1"); err != nil || !ok || got.GetTotalBalance() != 12 {
		t.Errorf("view2.Get during v2 backfill = %v, %v, %v; want v1 total=12", got, ok, err)
	}

	// Let v2 finish backfilling and atomically flip active_version -> 2.
	close(v2Release)
	eventually(t, "active view version flips atomically to v2", func() bool {
		got, ok, err := view2.Get(ctx, "acct-1")
		return err == nil && ok && got.GetTotalBalance() == 1200
	})

	// Stop v1 and verify live writes continue updating v2 cleanly.
	stop1()
	<-done1

	res3, err := f.deposit.Execute(ctx, depositReq("acct-1", 3))
	if err != nil {
		t.Fatal(err)
	}
	v2Got, ok, err := view2.Get(ctx, "acct-1", urdr.After(res3.Token))
	if err != nil || !ok || v2Got.GetTotalBalance() != 1500 || v2Got.GetAccountCount() != 3 {
		t.Errorf("v2 Get after live write = %v, %v, %v; want total=1500 count=3", v2Got, ok, err)
	}

	st, err := app2.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Projections) != 1 || st.Projections[0].Name != "account_totals" || st.Projections[0].Behind != 0 {
		t.Errorf("app2.Status().Projections = %+v, want account_totals caught up", st.Projections)
	}
}

func TestStreamViewGetManyOmitsMissingAndReturnsIndependentMessages(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	view := urdr.NewStreamView(f.app, f.accounts, "many_accounts", projectAccountView)
	f.migrate(t)
	ctx := t.Context()
	for _, id := range []string{"a", "b"} {
		if _, err := f.open.Execute(ctx, openReq(id, id+"@example.com")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.deposit.Execute(ctx, depositReq(id, 100)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := view.GetMany(ctx, []string{"b", "missing", "a", "b"})
	if err != nil || len(got) != 2 || got["a"].GetBalance() != 100 || got["b"].GetAccountId() != "b" {
		t.Fatalf("GetMany = %v, %v", got, err)
	}
	got["a"].SetBalance(999)
	again, err := view.GetMany(ctx, []string{"a"})
	if err != nil || again["a"].GetBalance() != 100 {
		t.Fatalf("caller mutation changed view: %v %v", again, err)
	}
	empty, err := view.GetMany(ctx, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty = %v %v", empty, err)
	}
}

// A stream view's rebuild folds the events it replays: it reads a stream
// only when the events before the ones at hand are no longer at hand.
func TestStreamViewRebuildFoldsTheEventsItReplays(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	calls := &dbCalls{}
	_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	app := urdr.New(open())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	opened := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount)
	deposits := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId,
		func(_ Account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			events := make([]*testv1.AccountEvent, cmd.GetAmount())
			for i := range events {
				events[i] = testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build()
			}
			return events, nil
		})
	view := urdr.NewStreamView(app, accounts, "replayed_accounts", projectAccountView)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	rebuild := func() int64 {
		t.Helper()
		calls.n.Store(0)
		if err := view.Rebuild(ctx); err != nil {
			t.Fatal(err)
		}
		return calls.n.Load()
	}
	shardOf := func(token string) int16 {
		t.Helper()
		keys, err := store.ParseToken(token)
		if err != nil || len(keys) == 0 {
			t.Fatalf("token %q: %v", token, err)
		}
		return keys[0].Shard
	}
	without := rebuild()
	const streams = 20
	shards := map[int16]string{}
	for i := range streams {
		id := fmt.Sprintf("short-%d", i)
		res, err := opened.Execute(ctx, openReq(id, id+"@example.com"))
		if err != nil {
			t.Fatal(err)
		}
		shards[shardOf(res.Token)] = id
		if _, err := deposits.Execute(ctx, depositReq(id, 2)); err != nil {
			t.Fatal(err)
		}
	}
	// A read of events for each shard that has some, the writes of one with
	// the next, and the last shard's writes.
	if with := rebuild(); with > without+int64(len(shards))+1 {
		t.Fatalf("a rebuild of %d streams in %d shards used %d database calls, %d without them; want at most %d",
			streams, len(shards), with, without, without+int64(len(shards))+1)
	}

	// A stream of more events than a read takes is folded on from one read
	// to the next, and one whose events are further apart is read.
	res, err := opened.Execute(ctx, openReq("apart", "apart@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	shard := shardOf(res.Token)
	shards[shard] = "apart"
	if _, err := deposits.Execute(ctx, depositReq("apart", 5)); err != nil {
		t.Fatal(err)
	}
	long := ""
	for i := 0; long == ""; i++ {
		id := fmt.Sprintf("long-%d", i)
		res, err := opened.Execute(ctx, openReq(id, id+"@example.com"))
		if err != nil {
			t.Fatal(err)
		}
		shards[shardOf(res.Token)] = id
		if shardOf(res.Token) == shard {
			long = id
		}
	}
	if _, err := deposits.Execute(ctx, depositReq(long, 450)); err != nil {
		t.Fatal(err)
	}
	if _, err := deposits.Execute(ctx, depositReq("apart", 7)); err != nil {
		t.Fatal(err)
	}
	// The shard of the long stream is read three times, and the stream that
	// is apart once more.
	if with := rebuild(); with > without+int64(len(shards))+1+2+1 {
		t.Fatalf("a rebuild with a long stream used %d database calls, %d without events; want at most %d",
			with, without, without+int64(len(shards))+1+2+1)
	}
	for id, want := range map[string]int64{"short-0": 2, "apart": 12, long: 450} {
		got, ok, err := view.Get(ctx, id)
		if err != nil || !ok || got.GetBalance() != want {
			t.Errorf("the rebuilt view of %s = %v, %v, %v; want a balance of %d", id, got, ok, err, want)
		}
	}
}
