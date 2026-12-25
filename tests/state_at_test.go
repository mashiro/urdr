package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// countedHistory counts the events its Cell returns to build states from.
type countedHistory struct {
	urdr.Cell
	events atomic.Int64
}

func (c *countedHistory) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	res, err := c.Cell.ReadHistory(ctx, r)
	c.events.Add(int64(len(res.GetRecords())))
	return res, err
}

// coldAccount stores n deposits of 1 in the account 1 and returns the accounts of
// another process with nothing kept, and what it reads.
func coldAccount(t *testing.T, n int, every uint64) (*fixture, *countedHistory) {
	t.Helper()
	f := newFixture(t)
	f.accounts.SnapshotEvery(every, "account-1")
	f.migrate(t)
	for range n {
		if _, err := f.deposit.Execute(t.Context(), depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	cell := &countedHistory{Cell: f.another()}
	other := accountFixture(nil, nil, urdr.New(cell))
	other.accounts.SnapshotEvery(every, "account-1")
	return other, cell
}

// A reactor that catches up on a long stream asks for the state at one version
// after another. The stream's snapshot is of a later version then.
func TestStateAtReadsEachEventOnce(t *testing.T) {
	t.Parallel()
	for name, every := range map[string]uint64{"events": 0, "a later snapshot": 20} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const n = 20
			f, cell := coldAccount(t, n, every)
			for version := uint64(1); version < n; version++ {
				state, at, err := f.accounts.StateAt(t.Context(), "1", version)
				if err != nil || at != version || state.Balance != int64(version) {
					t.Fatalf("state at %d = %+v at %d, %v", version, state, at, err)
				}
			}
			if got := cell.events.Load(); got != n-1 {
				t.Errorf("read %d events for %d versions, want each once", got, n-1)
			}
		})
	}
}

// The same holds when the reactor handles only some of the events.
func TestStateAtSkipsVersions(t *testing.T) {
	t.Parallel()
	const n = 40
	f, cell := coldAccount(t, n, n)
	for version := uint64(3); version < n; version += 9 {
		state, _, err := f.accounts.StateAt(t.Context(), "1", version)
		if err != nil || state.Balance != int64(version) {
			t.Fatalf("state at %d = %+v, %v", version, state, err)
		}
	}
	if got := cell.events.Load(); got > n {
		t.Errorf("read %d events of a stream of %d", got, n)
	}
}

// A reactor that follows a stream in a process without its commands does not
// keep all of its events.
func TestStateAtKeepsTheStateOfALongStream(t *testing.T) {
	t.Parallel()
	const n, every = 60, 5
	f, cell := coldAccount(t, n, every)
	decoded := 0
	f.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		decoded++
		return e
	})
	for version := uint64(1); version <= n; version++ {
		state, _, err := f.accounts.StateAt(t.Context(), "1", version)
		if err != nil || state.Balance != int64(version) {
			t.Fatalf("state at %d = %+v, %v", version, state, err)
		}
	}
	if got := cell.events.Load(); got > n {
		t.Errorf("read %d events of a stream of %d", got, n)
	}
	if decoded > n*(every+1) {
		t.Errorf("applied %d events for %d states, want at most %d for each", decoded, n, every+1)
	}
}

// What is kept of an old version does not take the place of a snapshot.
func TestStateAtLeavesTheSnapshotToLaterReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, cell := coldAccount(t, 301, 5)
	if _, _, err := f.accounts.StateAt(ctx, "1", 3); err != nil {
		t.Fatal(err)
	}
	cell.events.Store(0)
	if state, _, err := f.accounts.StateAt(ctx, "1", 301); err != nil || state.Balance != 301 {
		t.Fatalf("state at 301 = %+v, %v", state, err)
	}
	if got := cell.events.Load(); got != 1 {
		t.Errorf("read %d events for version 301, want the one after the snapshot", got)
	}
	cell.events.Store(0)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil || res.State.Balance != 302 {
		t.Fatalf("deposit = %+v, %v", res, err)
	}
	if got := cell.events.Load(); got > 1 {
		t.Errorf("read %d events for a command, want the one after the snapshot", got)
	}
}

// A snapshot that does not decode is left out when it is kept, as when it is
// read.
func TestStateAtWithAKeptSnapshotThatDoesNotDecode(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.accounts.SnapshotEvery(2, "account-1")
	f.accounts.SnapshotWith(func(Account) ([]byte, error) { return []byte("x"), nil },
		func([]byte) (Account, error) { return Account{}, errors.New("not a snapshot") })
	f.migrate(t)
	for range 2 {
		if _, err := f.deposit.Execute(t.Context(), depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	if state, _, err := f.accounts.StateAt(t.Context(), "1", 2); err != nil || state.Balance != 2 {
		t.Errorf("state at 2 = %+v, %v, want the balance 2", state, err)
	}
}

// The states of older versions are right whatever the process keeps of the
// stream, and reading them does not disturb what it keeps.
func TestStateAtAVersionBeforeTheKeptEvents(t *testing.T) {
	t.Parallel()
	for name, every := range map[string]uint64{"events": 0, "snapshots": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			if every > 0 {
				f.accounts.SnapshotEvery(every, "account-1")
			}
			f.migrate(t)
			for range 7 {
				if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
					t.Fatal(err)
				}
			}
			for _, version := range []uint64{7, 2, 5, 1, 6, 3} {
				state, at, err := f.accounts.StateAt(ctx, "1", version)
				if err != nil || at != version || state.Balance != int64(version) {
					t.Fatalf("state at %d = %+v at %d, %v", version, state, at, err)
				}
			}
			res, err := f.deposit.Execute(ctx, depositReq("1", 1))
			if err != nil || res.Version != 8 || res.State.Balance != 8 {
				t.Fatalf("deposit after reading older versions = %+v, %v", res, err)
			}
		})
	}
}
