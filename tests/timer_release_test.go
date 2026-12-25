package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func limitedDeposit(f *fixture, rules string, account func(*testv1.LimitedDepositRequest) string) *urdr.Command[Account, *testv1.LimitedDepositRequest] {
	return urdr.NewCommandWith(f.accounts, account,
		func(context.Context, *testv1.LimitedDepositRequest) (limit, error) { return limit{Max: 1 << 40}, nil }, depositUpTo,
		urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.LimitedDepositRequest](rules))
}

// While a release is rolled out, processes that cannot run a command find it due.
// They neither commit its firing, so that it can still be canceled, nor keep
// other commands or the processes of the other release from running.
func TestADueCommandWaitsForAReleaseThatCanRunIt(t *testing.T) {
	t.Parallel()
	for name, bind := range map[string]func(old *fixture){
		"without the command":     func(*fixture) {},
		"with other target rules": func(old *fixture) { limitedDeposit(old, "former", (*testv1.LimitedDepositRequest).GetAccountId) },
		"with another stream under the same rules": func(old *fixture) {
			limitedDeposit(old, "current", func(*testv1.LimitedDepositRequest) string { return "moved" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, another := testCellStore(t, 1, time.Hour)
			next, old := newFixtureFor(db, another), newFixtureFor(db, another)
			added := limitedDeposit(next, "current", (*testv1.LimitedDepositRequest).GetAccountId)
			bind(old)
			next.migrate(t)
			// More than one page of the due queue, all before the other command.
			const waiting = 101
			due := time.Now().Add(-time.Minute)
			var first urdr.Reservation
			for i := range waiting {
				r, err := scheduleNew(ctx, added, fmt.Sprint("added-", i), due, limitedReq("added", 1))
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 {
					first = r
				}
			}
			if _, err := scheduleNew(ctx, old.deposit, "kept", due.Add(time.Second), depositReq("kept", 1)); err != nil {
				t.Fatal(err)
			}

			run(t, old.app)
			eventually(t, "the old release runs its command", func() bool { return old.balance(t, "kept") == 1 })
			for _, sc := range schedules(t, old.cell) {
				if sc.Timer.Command != "urdrtest.v1.DepositRequest" && (sc.Firing || sc.Attempts != 0) {
					t.Fatalf("%s is firing after %d attempts, but no process can run it", sc.Timer.ID, sc.Attempts)
				}
			}
			status, err := added.Unschedule(ctx, first, limitedReq("added", 1))
			wantStatus(t, "a cancellation", status, err, urdr.ReservationCanceled, 2, 2)

			run(t, next.app)
			eventually(t, "the new release runs the others beside the old one", func() bool { return next.balance(t, "added") == waiting-1 })
		})
	}
}

// brokenShard fails to read the due commands of the first shard.
type brokenShard struct{ urdr.Cell }

func (c brokenShard) ScanState(ctx context.Context, r *urdrv1.ScanStateRequest) (*urdrv1.ScanStateResponse, error) {
	if r.GetShard() == 0 && strings.HasPrefix(r.GetPrefix(), "due/") {
		return nil, connect.NewError(connect.CodeDataLoss, "the shard is damaged")
	}
	return c.Cell.ScanState(ctx, r)
}

func TestAFailedShardLeavesTheTimersOfOthersAlone(t *testing.T) {
	t.Parallel()
	db, another := testCellStore(t, 4, time.Hour)
	f := newFixtureFor(db, func() urdr.Cell { return brokenShard{another()} })
	f.migrate(t)
	run(t, f.app)
	for shard := 1; shard < 4; shard++ {
		id := timerOn(shard, 4)
		if _, err := scheduleNew(t.Context(), f.deposit, id, time.Now(), depositReq(id, 1)); err != nil {
			t.Fatal(err)
		}
		eventually(t, fmt.Sprintf("shard %d fires", shard), func() bool { return f.balance(t, id) == 1 })
	}
}

// foreignTimers puts due commands that no process has before those of the first
// shard. A limit of 0 lets new ones arrive as fast as they are read.
type foreignTimers struct {
	urdr.Cell
	limit int
	due   func() time.Time
}

func (c *foreignTimers) ScanState(ctx context.Context, r *urdrv1.ScanStateRequest) (*urdrv1.ScanStateResponse, error) {
	if r.GetShard() != 0 || !strings.HasPrefix(r.GetPrefix(), "due/") {
		return c.Cell.ScanState(ctx, r)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next := 0
	if _, last, ok := strings.Cut(r.GetAfter(), "/foreign/"); ok {
		next, _ = strconv.Atoi(last)
	} else if r.GetAfter() != "" {
		return c.Cell.ScanState(ctx, r)
	}
	var out []*urdrv1.StateEntry
	for len(out) < int(r.GetLimit()) && (c.limit == 0 || next < c.limit) {
		next++
		out = append(out, urdrv1.StateEntry_builder{
			Key:   fmt.Sprintf("%s%020d/foreign/%012d", r.GetPrefix(), c.due().UnixMicro(), next),
			Value: []byte(`{"Due":1,"Command":"another.Command","Rules":"1"}`), Version: 1,
		}.Build())
	}
	if len(out) > 0 {
		return urdrv1.ScanStateResponse_builder{Entries: out}.Build(), nil
	}
	return c.Cell.ScanState(ctx, r)
}

func TestForeignCommandsLeaveOtherTimersAlone(t *testing.T) {
	t.Parallel()
	past := func() time.Time { return time.UnixMicro(1) }
	for name, c := range map[string]struct {
		foreign foreignTimers
		shard   int
	}{
		"new ones are due now":       {foreignTimers{due: time.Now}, 1},
		"new ones are long past due": {foreignTimers{due: past}, 1},
		"many on the same shard":     {foreignTimers{due: past, limit: 2500}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, another := testCellStore(t, 2, time.Hour)
			c.foreign.Cell = another()
			f := newFixtureFor(db, func() urdr.Cell { return &c.foreign })
			f.migrate(t)
			run(t, f.app)
			id := timerOn(c.shard, 2)
			if _, err := scheduleNew(t.Context(), f.deposit, id, time.Now(), depositReq(id, 1)); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the command runs", func() bool { return f.balance(t, id) == 1 })
		})
	}
}

// timerOn returns an ID whose deposit timer is on the shard.
func timerOn(shard, shards int) string {
	for i := 0; ; i++ {
		id := fmt.Sprint("t", i)
		if shard == cellstate.TimerShard(shards, cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: "urdrtest.v1.DepositRequest", ID: id})) {
			return id
		}
	}
}

// damagedTimer fails to read one timer.
type damagedTimer struct{ urdr.Cell }

func (c damagedTimer) GetState(ctx context.Context, r *urdrv1.GetStateRequest) (*urdrv1.GetStateResponse, error) {
	if slices.ContainsFunc(r.GetKeys(), func(k string) bool { return strings.HasSuffix(k, "/damaged") }) {
		return nil, connect.NewError(connect.CodeDataLoss, "the timer is damaged")
	}
	return c.Cell.GetState(ctx, r)
}

func TestADamagedTimerLeavesTheOthersOfItsShardAlone(t *testing.T) {
	t.Parallel()
	db, another := testCellStore(t, 1, time.Hour)
	f := newFixtureFor(db, func() urdr.Cell { return damagedTimer{another()} })
	f.migrate(t)
	due := time.Now().Add(-time.Minute)
	for i, id := range []string{"damaged", "healthy"} {
		if _, err := scheduleNew(t.Context(), f.deposit, id, due.Add(time.Duration(i)*time.Second), depositReq(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	run(t, f.app)
	eventually(t, "the other timer runs", func() bool { return f.balance(t, "healthy") == 1 })
}
