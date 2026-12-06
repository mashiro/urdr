package sqlite_test

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlite/sqlitetest"
	"github.com/mashiro/urdr/store/storetest"
)

// The adapter does what store.Store asks. It takes no Signal and no
// Leases: a Store opened again on the file plays another process.
func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Database {
		path := filepath.Join(t.TempDir(), "urdr.db")
		first := sqlitetest.Open(t, path)
		return storetest.Database{
			Open:       func() store.Store { return sqlitetest.Open(t, path) },
			OneProcess: true,
			// The tables' times are Unix microseconds.
			Lapse: func() {
				past := time.Now().Add(-time.Second).UnixMicro()
				for _, q := range []string{
					`UPDATE urdr_schedule SET retry_at = %d WHERE retry_at IS NOT NULL`,
					`UPDATE urdr_requests SET claimed_until = %d WHERE claimed_until IS NOT NULL`,
				} {
					if _, err := first.DB().ExecContext(t.Context(), fmt.Sprintf(q, past)); err != nil {
						t.Fatal(err)
					}
				}
			},
		}
	})
}
