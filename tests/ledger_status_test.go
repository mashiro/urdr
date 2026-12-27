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
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

func TestStatusTellsWhetherTheSkipLedgerIsThere(t *testing.T) {
	ctx := t.Context()
	skips := filepath.Join(t.TempDir(), "skips")
	if err := os.Mkdir(skips, 0700); err != nil {
		t.Fatal(err)
	}
	bare := urdrtest.NewCluster()
	f := newFixtureFor(nil, func() urdr.Cell { return bare })
	for _, name := range []string{"mail", "payments"} {
		a := urdr.NewAction(f.app, name)
		if err := ops.RecordSkips(ctx, a, recovery.SkipDirectory(skips)); err != nil {
			t.Fatal(err)
		}
		urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, name, func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil })
	}
	see := func(when string, state ops.LedgerState) string {
		t.Helper()
		st, err := ops.ReadStatus(ctx, f.app)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Ledgers) != 1 || st.Ledgers[0].ID == "" {
			t.Fatalf("%s: %+v", when, st.Ledgers)
		}
		id := st.Ledgers[0].ID
		want := []ops.Ledger{{Kind: ops.LedgerSkips, State: state, ID: id, Groups: []string{"mail", "payments"}}}
		if !reflect.DeepEqual(st.Ledgers, want) {
			t.Fatalf("%s: %+v, want %+v", when, st.Ledgers, want)
		}
		return id
	}
	f.migrate(t)
	id := see("after Migrate", ops.LedgerReady)

	stop := run(t, f.app)
	srv := httptest.NewServer(admin.Standalone(bare))
	defer srv.Close()
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	awaitRecorded(t, client)
	stop()

	if err := os.Rename(skips, skips+"-away"); err != nil {
		t.Fatal(err)
	}
	see("with the directory away", ops.LedgerUnavailable)
	if err := os.Mkdir(skips, 0700); err != nil {
		t.Fatal(err)
	}
	if again := see("with an empty directory", ops.LedgerOther); again != id {
		t.Fatalf("the Cell requires %q, before %q", again, id)
	}

	// A console over the storage does not use the ledger.
	res, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.GetLedgers(); len(got) != 1 || got[0].GetKind() != urdrv1.LedgerStatus_KIND_SKIPS || got[0].GetId() != id || got[0].GetState() != urdrv1.LedgerStatus_STATE_REQUIRED {
		t.Fatal("the standalone console has", got)
	}
}
