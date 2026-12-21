package adminsvc

import (
	"testing"
	"time"
)

// SetQuietEvery shortens the checkpoint interval for a watch test.
func SetQuietEvery(t *testing.T, d time.Duration) {
	old := quietEvery
	quietEvery = d
	t.Cleanup(func() { quietEvery = old })
}
