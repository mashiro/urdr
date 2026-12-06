package mysql_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/mysql"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
	"github.com/mashiro/urdr/store/storetest"
)

// The adapter, which is store/sql on MySQL's dialect, does what
// store.Store asks, with its own Signal (polling) and Leases (GET_LOCK)
// and with ones that fail.
func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Database {
		dsn := mysqltest.DSN(t)
		// One pool for the test's own statements.
		first := mysqltest.OpenDSN(t, dsn)
		return storetest.Database{
			Open: func() store.Store { return mysqltest.OpenDSN(t, dsn) },
			OpenWith: func(signal coord.Signal, leases coord.Leases) store.Store {
				var opts []mysql.Option
				if signal != nil {
					opts = append(opts, mysql.WithSignal(signal))
				}
				if leases != nil {
					opts = append(opts, mysql.WithLeases(leases))
				}
				return mysqltest.OpenDSN(t, dsn, opts...)
			},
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
