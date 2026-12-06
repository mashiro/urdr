package coordtest_test

import (
	"testing"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
)

// The Hub is a Signal and Leases that work, so it passes the contract's
// tests itself.

func TestSignal(t *testing.T) {
	t.Parallel()
	coordtest.TestSignal(t, func(*testing.T) (a, b coord.Signal) {
		h := &coordtest.Hub{}
		return h, h
	})
}

func TestLeases(t *testing.T) {
	t.Parallel()
	coordtest.TestLeases(t, func(*testing.T) (a, b coord.Leases) {
		h := &coordtest.Hub{}
		return h, h
	})
}

// A RevokedLeases needs no constructor: Revoke on one that gave no lease
// yet loses the leases it gives afterwards.
func TestRevokedLeasesZeroValue(t *testing.T) {
	t.Parallel()
	var leases coordtest.RevokedLeases
	leases.Revoke()
	leases.Revoke()
	l, ok, err := leases.TryAcquire(t.Context(), "reactor")
	if err != nil || !ok {
		t.Fatalf("TryAcquire: %v, %v", ok, err)
	}
	select {
	case <-l.Lost():
	default:
		t.Fatal("a lease of revoked Leases is not lost")
	}
}
