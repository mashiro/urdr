package urdr_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mashiro/urdr"
)

// A process that stops leaves no lease behind, whenever it stops: while
// its reactors take their leases too. The process that takes its place
// would wait for such a lease to expire.
func TestAStoppedProcessLeavesNoLeaseBehind(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	reminder(f, urdr.NewReactor(f.app, "reminder"))
	f.migrate(t)
	for i := range 100 {
		g := anotherProcess(f)
		reminder(g, urdr.NewReactor(g.app, "reminder"))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			g.app.Run(ctx)
			close(done)
		}()
		// Somewhere in the first moments, in which the leases are taken.
		time.Sleep(time.Duration(rand.IntN(40000)) * time.Microsecond)
		cancel()
		<-done
		var left int
		if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM urdr_leases`).Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left != 0 {
			t.Fatalf("stop %d left %d leases behind, want none", i, left)
		}
	}
}
