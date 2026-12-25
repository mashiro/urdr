package urdr_test

import (
	"maps"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

// An operator restores a backup and rebooks what the ledger shows to be safe,
// also a reservation from after the backup. The balances tell what ran.
func TestAnOperatorRebooksFromTheLedger(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	ledger := recovery.TimerDirectory(t.TempDir())
	storage := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 4})
	before := newFixtureFor(nil, func() urdr.Cell { return ops.RecordTimers(storage, ledger) })
	if err := before.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	reserve := func(id string) urdr.Reservation {
		t.Helper()
		r, err := scheduleNew(ctx, before.deposit, id, time.Now(), depositReq(id, 1))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	reserve("waits")
	canceled := reserve("canceled")
	restore := storage.Backup()
	reserve("later")
	if _, err := before.deposit.Unschedule(ctx, canceled, depositReq("canceled", 1)); err != nil {
		t.Fatal(err)
	}

	copied := restore()
	db := copied.Recovery(recovery.EpochDirectory(t.TempDir()))
	if err := db.Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	report, err := db.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a := recovery.Approval{Epoch: report.Epoch, Digest: report.Digest(), Operator: "ops", Evidence: map[recovery.Question]string{}}
	for _, q := range report.Questions {
		a.Evidence[q] = "nothing was lost"
	}
	if a.Timers, _, err = recovery.ReviewTimers(ctx, db, ledger); err != nil || a.Timers.Unfired != 2 || a.Timers.Ended != 1 {
		t.Fatal(a.Timers, err)
	}
	if err := db.Resume(ctx, a); err != nil {
		t.Fatal(err)
	}

	cell, err := copied.Reopen()
	if err != nil {
		t.Fatal(err)
	}
	_, err = operatorClient(t, newFixtureFor(nil, func() urdr.Cell { return cell }).app).ReviewScheduledCommands(ctx, &urdrv1.ReviewScheduledCommandsRequest{})
	wantCode(t, err, connect.CodeFailedPrecondition)

	after := newFixtureFor(nil, func() urdr.Cell { return ops.RecordTimers(cell, ledger) })
	ops := operatorClient(t, after.app)
	keys, verdicts := map[string]string{}, map[string]string{}
	for page, last := 0, ""; ; page++ {
		res, err := ops.ReviewScheduledCommands(ctx, urdrv1.ReviewScheduledCommandsRequest_builder{Limit: 1, AfterKey: last}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if len(res.GetCommands()) == 0 {
			break
		}
		if page > 3 || len(res.GetCommands()) != 1 {
			t.Fatal(page, res)
		}
		e := res.GetCommands()[0]
		last, keys[e.GetTimerId()] = e.GetKey(), e.GetKey()
		held := ",removed"
		if e.GetHeld() {
			held = ",held"
		}
		verdicts[e.GetTimerId()] = e.GetVerdict().String()[len("SCHEDULED_COMMAND_VERDICT_"):] + held
		if e.GetCommand() != "urdrtest.v1.DepositRequest" || e.GetEpoch() != report.Previous {
			t.Error(e)
		}
	}
	if want := map[string]string{"waits": "UNFIRED,held", "canceled": "CANCELED,held", "later": "UNFIRED,removed"}; !maps.Equal(verdicts, want) {
		t.Fatalf("the evidence is %v, want %v", verdicts, want)
	}

	rebook := func(key string) (string, error) {
		res, err := ops.RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: key, Evidence: "ticket 3"}.Build())
		return res.GetKey(), err
	}
	for _, name := range []string{"waits", "later"} {
		first, err := rebook(keys[name])
		again, repeated := rebook(keys[name])
		if err != nil || repeated != nil || first == "" || first == keys[name] || again != first {
			t.Errorf("%s goes on as %q and then %q: %v, %v", name, first, again, err, repeated)
		}
	}
	_, err = rebook(keys["canceled"])
	wantCode(t, err, connect.CodeFailedPrecondition)
	_, err = rebook("timer/unknown")
	wantCode(t, err, connect.CodeNotFound)

	run(t, after.app)
	urdrtest.Settle(t, after.app)
	for name, want := range map[string]int64{"waits": 1, "later": 1, "canceled": 0} {
		if got := after.balance(t, name); got != want {
			t.Errorf("%s has the balance %d, want %d", name, got, want)
		}
	}
}
