package recovery_test

import (
	"os"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/recovery"
)

func TestActionSkipLedger(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	d := recovery.SkipDirectory(path)
	id, err := d.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s := recovery.ActionSkip{Source: "shop", Epoch: recovery.NewEpoch(), Operation: "../a", Group: "notices", Position: "first", Processing: []string{"mail", "sms"}, Actor: "alice"}
	if err := d.FinishActionSkip(ctx, id, s); err == nil {
		t.Fatal("confirmed before preparation")
	}
	for range 2 {
		if err := d.PrepareActionSkip(ctx, id, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.FinishActionSkip(ctx, "other", s); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("confirmed a skip on another ledger: %v", err)
	}
	changed := s
	changed.Processing = []string{"mail"}
	if err := d.FinishActionSkip(ctx, id, changed); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal(err)
	}
	for _, confirmed := range []bool{false, true, true} {
		if confirmed {
			if err := d.FinishActionSkip(ctx, id, s); err != nil {
				t.Fatal(err)
			}
		}
		count := 0
		err := recovery.SkipDirectory(path).VisitActionSkips(ctx, id, func(got recovery.ActionSkip, done bool) error {
			count++
			if done != confirmed || got.Actor != "alice" || len(got.Processing) != 2 || got.Processing[1] != "sms" || got.Position != "first" || got.Operation != s.Operation || got.Epoch != s.Epoch {
				t.Fatalf("got %+v, confirmed %v", got, done)
			}
			return nil
		})
		if err != nil || count != 1 {
			t.Fatal(err, count)
		}
	}
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 3 {
		t.Fatal(err, files)
	}
	if err := os.WriteFile(path+"/"+files[0].Name(), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := d.VisitActionSkips(ctx, id, func(recovery.ActionSkip, bool) error { return nil }); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}

func TestSkipLedgerIdentity(t *testing.T) {
	path := t.TempDir()
	id := func(dir string) string {
		t.Helper()
		out, err := recovery.SkipDirectory(dir).Identity(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := id(path)
	if again := id(path); again != first {
		t.Errorf("the identity changed from %q to %q", first, again)
	}
	other := id(t.TempDir())
	d := recovery.SkipDirectory(path)
	if err := d.VisitActionSkips(t.Context(), other, func(recovery.ActionSkip, bool) error { return nil }); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("accepted an empty replacement ledger: %v", err)
	}
	if other == first {
		t.Errorf("an empty ledger has the identity %q too", other)
	}
}
