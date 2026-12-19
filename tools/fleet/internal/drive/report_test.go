package drive

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	var log strings.Builder
	log.WriteString("STEP A 1 servers\nnoise\n")
	Emit(&log, "SEED", "A", Drained{Seconds: .1, Committed: 64, Acked: 64, Complete: true})
	Emit(&log, "GATE", "A", Gate{Settled: true, Seconds: 30, Commands: 450, Last: "4 partitions"})
	Emit(&log, "DRAIN", "A", struct {
		Target int
		Drained
	}{0, Drained{Complete: true}})
	for _, rate := range []int{50, 100} {
		Emit(&log, "WINDOW", "A", Measured{Start: int64(rate), Window: Window{Target: rate, OK: rate, InWindow: rate - 1}})
		Emit(&log, "DRAIN", "A", struct {
			Target int
			Drained
		}{rate, Drained{Seconds: 1, Complete: rate == 50}})
	}
	Emit(&log, "NEXT", "A", 664)
	Emit(&log, "AUDIT", "A", Audit{Receipts: 664, Confirmed: 664})
	Emit(&log, "WINDOW", "B", Measured{Window: Window{Target: 50, Failed: 1}})
	Emit(&log, "NEXT", "B", 700)
	Emit(&log, "AUDIT", "B", "unconfirmed")

	stages, err := Parse(log.String())
	if err != nil || len(stages) != 2 || stages[0].Name != "A" || stages[1].Name != "B" {
		t.Fatal(stages, err)
	}
	a := stages[0]
	if a.Seed == nil || !a.Gate.Settled || a.Gate.Commands != 450 || len(a.Windows) != 2 || a.Carts != 664 || a.Audit.Confirmed != 664 {
		t.Fatal(a)
	}
	if a.Windows[0].Drain == nil || !a.Windows[0].Drain.Complete || a.Windows[1].Drain.Complete || a.Windows[1].InWindow != 99 || a.Windows[1].Start != 100 {
		t.Fatal(a.Windows)
	}
	if err = a.Complete([]int{50, 100}); err != nil {
		t.Fatal(err)
	}
	if a.Complete([]int{50, 100, 200}) == nil || a.Complete([]int{50, 200}) == nil {
		t.Fatal("missing or other windows")
	}
	b := stages[1]
	if b.Audit != nil || b.Gate != nil || b.Complete([]int{50}) == nil {
		t.Fatal(b)
	}
	Emit(&log, "FAILED", "C", "no roles")
	if stages, err = Parse(log.String()); err != nil || len(stages) != 3 || stages[2].Complete(nil) == nil || stages[2].Failed != "no roles" {
		t.Fatal(stages, err)
	}
	if _, err = Parse("WINDOW A {broken\n"); err == nil {
		t.Fatal("broken line")
	}
}
