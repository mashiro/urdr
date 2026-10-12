package urdr_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/postgres"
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
	var version int64
	if err := f.db.QueryRow(`SELECT version FROM urdr_snapshots WHERE stream_id = '1'`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 4 {
		t.Errorf("snapshot at version %d, want 4", version)
	}

	// Without the events the snapshot covers, the state still comes out
	// right: it was loaded from the snapshot.
	if _, err := f.db.Exec(`DELETE FROM urdr_events WHERE version <= 4`); err != nil {
		t.Fatal(err)
	}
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
	// A snapshot the new state type could not read.
	if _, err := f.db.Exec(`UPDATE urdr_snapshots SET data = '"not an account"'`); err != nil {
		t.Fatal(err)
	}

	app := urdr.New(postgres.New(f.pool))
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
	var data string
	if err := f.db.QueryRow(`SELECT convert_from(data, 'UTF8') FROM urdr_snapshots`).Scan(&data); err != nil {
		t.Fatal(err)
	}
	if data != "balance=7" {
		t.Errorf("snapshot = %q, want the stream's encoding", data)
	}
	if _, err := f.db.Exec(`DELETE FROM urdr_events`); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 8 {
		t.Errorf("balance = %d, want 8 from the snapshot", res.State.Balance)
	}
}
