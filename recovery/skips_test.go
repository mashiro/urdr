package recovery_test

import (
	"os"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/recovery"
)

func TestViewSkipLedger(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	ledger := recovery.SkipDirectory(path)
	s := recovery.ViewSkip{Source: "a", Epoch: recovery.NewEpoch(), Operation: "../op", View: "orders", Generation: "gen", Position: "event"}
	if err := ledger.FinishSkip(ctx, s, recovery.Omitted); err == nil {
		t.Fatal("skipped preparation")
	}
	for range 2 {
		if err := ledger.PrepareSkip(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	other := s
	other.Position = "another"
	if err := ledger.PrepareSkip(ctx, other); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal(err)
	}
	if err := ledger.FinishSkip(ctx, other, recovery.Applied); err == nil {
		t.Fatal("changed prepared operation")
	}
	check := func(want recovery.SkipResult) {
		t.Helper()
		count := 0
		err := recovery.SkipDirectory(path).VisitSkips(ctx, func(got recovery.ViewSkip, result recovery.SkipResult) error {
			count++
			if got != s || result != want {
				t.Fatalf("%+v %v", got, result)
			}
			return nil
		})
		if err != nil || count != 1 {
			t.Fatal(err, count)
		}
	}
	check(recovery.Preparing)
	answers := make(chan recovery.SkipResult, 8)
	for i := range cap(answers) {
		go func() {
			result := []recovery.SkipResult{recovery.Applied, recovery.Omitted}[i%2]
			if err := ledger.FinishSkip(ctx, s, result); err != nil {
				if connect.CodeOf(err) != connect.CodeAlreadyExists {
					t.Error(err)
				}
				result = recovery.Preparing
			}
			answers <- result
		}()
	}
	wins := map[recovery.SkipResult]int{}
	for range cap(answers) {
		wins[<-answers]++
	}
	if len(wins) != 2 || wins[recovery.Preparing] != 4 {
		t.Fatal(wins)
	}
	if err := ledger.PrepareSkip(ctx, s); err != nil {
		t.Fatal(err)
	}
	for result := range wins {
		if result != recovery.Preparing {
			check(result)
		}
	}
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) == 0 {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"/"+entries[0].Name(), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ledger.VisitSkips(ctx, func(recovery.ViewSkip, recovery.SkipResult) error { return nil }); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}
