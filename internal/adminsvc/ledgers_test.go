package adminsvc

import (
	"context"
	"testing"
	"testing/synctest"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// A filesystem that hangs ignores the deadline. The status must not wait for it
// or leave more and more reads behind.
func TestALedgerThatHangsIsAskedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, asked, back := new(LedgerProbe), 0, make(chan struct{})
		ask := func(context.Context) (string, error) {
			asked++
			<-back
			return "ledger", nil
		}
		for range 3 {
			if got := p.state(t.Context(), "skips", "ledger", ask); got != v.LedgerStatus_STATE_UNAVAILABLE {
				t.Fatal("a ledger that hangs is", got)
			}
		}
		if asked != 1 {
			t.Fatalf("asked %d times", asked)
		}
		close(back)
		synctest.Wait()
		if got := p.state(t.Context(), "skips", "ledger", ask); got != v.LedgerStatus_STATE_READY {
			t.Fatal("a ledger that is back is", got)
		}
	})
}
