package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
)

// wantHistory compares the stages that an admin client sees of an operation of
// user:42 on one target, the newest first.
func wantHistory(t *testing.T, app *urdr.App, kind v.RequestKind, operation, target string, want ...v.RunningOperation_Stage) {
	t.Helper()
	srv := httptest.NewServer(app.AdminHandler())
	defer srv.Close()
	res, err := adminClientAt(srv.URL).ListRequests(t.Context(), v.ListRequestsRequest_builder{Name: target, OperationId: operation}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var got []v.RunningOperation_Stage
	for _, r := range res.GetRequests() {
		if r.GetKind() != kind || r.GetActor() != "user:42" || r.GetOperationId() != operation {
			t.Fatal("the history has", r)
		}
		got = append(got, r.GetStage())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the history of %q has the stages %v, want %v", operation, got, want)
	}
}

func (f *fixture) unluckyProject(ctx context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
	if e.Event.GetDeposited().GetAmount() == 13 {
		return errors.New("unlucky")
	}
	return ledgerWriter(f.db)(ctx, e)
}

// unluckyLedger installs an observer that cannot apply a deposit of 13. It starts
// no worker.
func (f *fixture) unluckyLedger(t *testing.T) *urdr.View {
	t.Helper()
	ledger := urdr.NewView(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, f.unluckyProject)
	f.migrate(t, ledgerTable)
	return ledger
}

// skippableLedger installs an Action that cannot apply a deposit of 13. An
// operator may skip the event. It starts no worker.
func (f *fixture) skippableLedger(t *testing.T) *urdr.Action {
	t.Helper()
	ledger := urdr.NewAction(f.app, "ledger")
	reacting.OnEvery(ledger, f.accounts, "ledger", func(ctx context.Context, e reacting.Event[*testv1.AccountEvent]) error {
		return f.unluckyProject(ctx, urdr.Delivery[*testv1.AccountEvent]{Envelope: e.Envelope})
	}, urdr.WithOptionalProcessing())
	f.migrate(t, ledgerTable)
	return ledger
}

// deposits deposits the amounts into account 1, returning the last result.
func deposits(t *testing.T, f *fixture, amounts ...int64) urdr.Result[Account] {
	t.Helper()
	var last urdr.Result[Account]
	for _, amount := range amounts {
		res, err := f.deposit.Execute(context.Background(), depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	return last
}
