package urdr_test

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestSnapshotsLetLoadingSkipTheEventsBeforeThem(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-1")
	f.migrate(t)

	for range 5 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := f.cell.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "account", StreamId: "1", SnapshotStateVersion: "account-1"}.Build())
	if err != nil || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetVersion() != 5 {
		t.Fatal(page, err)
	}
	version := page.GetSnapshot().GetVersion()
	if version != 4 {
		t.Errorf("snapshot at version %d, want 4", version)
	}

	f = f.anotherProcess()
	f.accounts.SnapshotEvery(2, "account-1")
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 6 || res.Version != 6 {
		t.Errorf("result = %+v, want balance 6 at version 6", res)
	}
}

func TestSnapshotsOfAnotherStateVersionAreIgnored(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-1")
	f.migrate(t)
	for range 4 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := f.cell.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "account", StreamId: "1", SnapshotStateVersion: "account-2"}.Build())
	if err != nil || page.HasSnapshot() || len(page.GetRecords()) != 4 {
		t.Fatal(page, err)
	}
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	accounts.SnapshotEvery(2, "account-2")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	res, err := deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 5 {
		t.Errorf("balance = %d, want 5 rebuilt from events", res.State.Balance)
	}
}

func TestRepeatedCommandsReplayTheStateAtTheirVersionPastASnapshot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-1")
	f.migrate(t)

	first, err := f.deposit.Execute(ctx, withID(depositReq("1", 1), "k"))
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	again, err := f.deposit.Execute(ctx, withID(depositReq("1", 1), "k"))
	if err != nil {
		t.Fatal(err)
	}
	if again.State.Balance != first.State.Balance || again.Version != 1 {
		t.Errorf("repeat = %+v, want the state at version 1 (%+v)", again, first)
	}
}

func TestSnapshotsUseTheEncodingTheStreamSets(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-text")
	f.accounts.SnapshotWith(
		func(a Account) ([]byte, error) { return []byte(fmt.Sprintf("balance=%d", a.Balance)), nil },
		func(data []byte) (Account, error) {
			var a Account
			_, err := fmt.Sscanf(string(data), "balance=%d", &a.Balance)
			return a, err
		})
	f.migrate(t)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 7)); err != nil {
		t.Fatal(err)
	}
	page, err := f.cell.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "account", StreamId: "1", SnapshotStateVersion: "account-text"}.Build())
	if err != nil || len(page.GetRecords()) != 0 {
		t.Fatal(page, err)
	}
	var folded v.FoldedState
	if err := proto.Unmarshal(page.GetSnapshot().GetData(), &folded); err != nil {
		t.Fatal(err)
	}
	if string(folded.GetState()) != "balance=7" {
		t.Errorf("snapshot = %q, want the stream's encoding", folded.GetState())
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 8 {
		t.Errorf("balance = %d, want 8 from the snapshot", res.State.Balance)
	}
}
