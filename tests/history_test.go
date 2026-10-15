package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestHistoryReadsAStreamsEvents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}

	all, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[2].Version != 3 || all[2].Event.GetDeposited().GetAmount() != 3 ||
		all[2].Metadata.Command != "urdrtest.v1.DepositRequest" {
		t.Fatalf("history = %v", all)
	}
	page, err := f.accounts.History(ctx, "1", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 1 || page[0].Version != 2 {
		t.Errorf("the page after version 1 = %v, want version 2 alone", page)
	}
	none, err := f.accounts.History(ctx, "2", 0, 0)
	if err != nil || len(none) != 0 {
		t.Errorf("an empty stream's history = %v, %v", none, err)
	}
}

func TestStateAtBuildsAPastState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-v1")
	f.migrate(t)
	for _, amount := range []int64{1, 2, 3} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}

	past, at, err := f.accounts.StateAt(ctx, "1", 1)
	if err != nil || past.Balance != 1 || at != 1 {
		t.Errorf("state at 1 = %+v at %d, %v; want a balance of 1", past, at, err)
	}
	now, at, err := f.accounts.StateAt(ctx, "1", 0)
	if err != nil || now.Balance != 6 || at != 3 {
		t.Errorf("current state = %+v at %d, %v; want a balance of 6 at 3", now, at, err)
	}
	_, _, err = f.accounts.StateAt(ctx, "1", 4)
	wantCode(t, err, connect.CodeNotFound)
}
