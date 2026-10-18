package urdr_test

import (
	"context"
	"math"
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

func TestHistoryBeforePagesNewestFirstWhileNewEventsArrive(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := t.Context()
	for i := int64(1); i <= 7; i++ {
		if _, err := f.deposit.Execute(ctx, depositReq("1", i)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := f.accounts.HistoryBefore(ctx, "1", 0, 3)
	if err != nil || len(page) != 3 || page[0].Version != 7 || page[2].Version != 5 {
		t.Fatalf("latest: %v %v", page, err)
	}
	if page[0].Event.GetDeposited().GetAmount() != 7 || page[0].Metadata.Command != "urdrtest.v1.DepositRequest" {
		t.Fatal("event or metadata lost")
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 8)); err != nil {
		t.Fatal(err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", 5, 3)
	if err != nil || len(page) != 3 || page[0].Version != 4 || page[2].Version != 2 {
		t.Fatalf("older: %v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", 2, 3)
	if err != nil || len(page) != 1 || page[0].Version != 1 {
		t.Fatalf("oldest: %v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "1", 1, 3)
	if err != nil || len(page) != 0 {
		t.Fatalf("before first: %v %v", page, err)
	}
	page, err = f.accounts.HistoryBefore(ctx, "missing", 0, 3)
	if err != nil || len(page) != 0 {
		t.Fatalf("missing: %v %v", page, err)
	}
	_, err = f.accounts.HistoryBefore(ctx, "1", math.MaxUint64, 3)
	wantCode(t, err, connect.CodeInvalidArgument)
	for _, limit := range []int{0, -1} {
		_, err = f.accounts.HistoryBefore(ctx, "1", 0, limit)
		wantCode(t, err, connect.CodeInvalidArgument)
	}
}

func TestHistoryTakesVersionsAbove32Bits(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-v1")
	f.migrate(t)
	ctx := t.Context()
	if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	const above = math.MaxInt32 + 1
	page, err := f.accounts.HistoryBefore(ctx, "1", above, 3)
	if err != nil || len(page) != 1 || page[0].Version != 1 {
		t.Fatalf("before %d: %v %v", uint64(above), page, err)
	}
	_, _, err = f.accounts.StateAt(ctx, "1", above)
	wantCode(t, err, connect.CodeNotFound)
	// No stored version exceeds math.MaxInt64, so nothing comes after it.
	for _, after := range []uint64{math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64} {
		page, err := f.accounts.History(ctx, "1", after, 2)
		if err != nil || len(page) != 0 {
			t.Errorf("after %d: %v %v", after, page, err)
		}
	}
}
