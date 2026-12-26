package urdr_test

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

func TestStatusTellsWhetherTheLedgersAreThere(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	timers, work := filepath.Join(root, "timers"), filepath.Join(root, "work")
	for _, dir := range []string{timers, work} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	bare := urdrtest.NewCluster()
	f := newFixtureFor(nil, func() urdr.Cell { return ops.RecordTimers(bare, recovery.TimerDirectory(timers)) })
	dir := recovery.SkipDirectory(t.TempDir())
	skipID, err := dir.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"mail", "payments"} {
		a := urdr.NewAction(f.app, name)
		if err := ops.RecordWork(ctx, a, recovery.WorkDirectory(work)); err != nil {
			t.Fatal(err)
		}
		if name == "mail" {
			if err := ops.RecordSkips(ctx, a, dir); err != nil {
				t.Fatal(err)
			}
		}
		urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, name, func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil })
	}
	skipState := ops.LedgerReady
	see := func(when string, timers, work ops.LedgerState) (ids [2]string) {
		t.Helper()
		st, err := ops.ReadStatus(ctx, f.app)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Ledgers) != 3 || st.Ledgers[0].ID == "" || st.Ledgers[1].ID == "" {
			t.Fatalf("%s: %+v", when, st.Ledgers)
		}
		ids = [2]string{st.Ledgers[0].ID, st.Ledgers[1].ID}
		want := []ops.Ledger{
			{Kind: ops.LedgerTimers, State: timers, ID: ids[0]},
			{Kind: ops.LedgerWork, State: work, ID: ids[1], Groups: []string{"mail", "payments"}},
			{Kind: ops.LedgerSkips, State: skipState, ID: skipID, Groups: []string{"mail"}},
		}
		if !reflect.DeepEqual(st.Ledgers, want) {
			t.Fatalf("%s: %+v, want %+v", when, st.Ledgers, want)
		}
		return ids
	}
	f.migrate(t)
	ids := see("after Migrate", ops.LedgerReady, ops.LedgerReady)

	// An interrupted Migrate leaves the last shard without the mark.
	last := bare.Shards() - 1
	var mark cellstate.TimerLedgerMark
	if _, err := cellstate.Get(ctx, bare, last, cellstate.TimerLedgerKey, &mark); err != nil {
		t.Fatal(err)
	}
	if err := cellstate.Apply(ctx, bare, last, cellstate.Put(cellstate.TimerLedgerKey, cellstate.TimerLedgerMark{}, cellstate.Any)); err != nil {
		t.Fatal(err)
	}
	see("with one shard missing", ops.LedgerPartial, ops.LedgerReady)
	f.migrate(t)

	stop := run(t, f.app)
	srv := httptest.NewServer(admin.Standalone(bare))
	defer srv.Close()
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	awaitRecorded(t, client)
	stop()

	if err := os.Rename(string(dir), string(dir)+"-away"); err != nil {
		t.Fatal(err)
	}
	skipState = ops.LedgerUnavailable
	for _, dir := range []string{timers, work} {
		if err := os.Rename(dir, dir+"-away"); err != nil {
			t.Fatal(err)
		}
	}
	see("with the directories away", ops.LedgerUnavailable, ops.LedgerUnavailable)
	if err := os.Mkdir(string(dir), 0700); err != nil {
		t.Fatal(err)
	}
	skipState = ops.LedgerOther
	if err := os.Mkdir(timers, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(work+"-away", work); err != nil {
		t.Fatal(err)
	}
	if again := see("with an empty directory", ops.LedgerOther, ops.LedgerReady); again != ids {
		t.Fatalf("the Cell requires %q, before %q", again, ids)
	}

	// A console over the storage does not use the ledgers.
	res, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.GetLedgers(); len(got) != 3 || got[2].GetKind() != urdrv1.LedgerStatus_KIND_SKIPS || got[2].GetId() != skipID || got[2].GetState() != urdrv1.LedgerStatus_STATE_REQUIRED || got[0].GetKind() != urdrv1.LedgerStatus_KIND_TIMERS || got[0].GetState() != urdrv1.LedgerStatus_STATE_REQUIRED || got[0].GetId() != ids[0] {
		t.Fatal("the standalone console has", got)
	}
}
