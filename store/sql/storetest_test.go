package sql_test

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
	"github.com/mashiro/urdr/store/storetest"
)

// options are the adapter's options for a Signal and Leases, either of
// which may be nil for its own.
func options(signal coord.Signal, leases coord.Leases) []urdrsql.Option {
	var opts []urdrsql.Option
	if signal != nil {
		opts = append(opts, urdrsql.WithSignal(signal))
	}
	if leases != nil {
		opts = append(opts, urdrsql.WithLeases(leases))
	}
	return opts
}

// lapse makes the claims in the adapter's tables, whose times are Unix
// microseconds, run out.
func lapse(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, q := range []string{
		`UPDATE urdr_schedule SET retry_at = %d WHERE retry_at IS NOT NULL`,
		`UPDATE urdr_requests SET claimed_until = %d WHERE claimed_until IS NOT NULL`,
	} {
		if _, err := db.ExecContext(t.Context(), fmt.Sprintf(q, time.Now().Add(-time.Second).UnixMicro())); err != nil {
			t.Fatal(err)
		}
	}
}

// The adapter does what store.Store asks on PostgreSQL's dialect, with
// its own Signal (polling) and Leases (session locks) and with ones that
// fail. store/mysql's tests run the same on MySQL's dialect.
func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Database {
		db := stdlib.OpenDBFromPool(postgrestest.Pool(t, postgrestest.MaxConns(32)))
		t.Cleanup(func() { _ = db.Close() })
		return storetest.Database{
			Open: func() store.Store { return urdrsql.New(db, postgres.Dialect) },
			OpenWith: func(signal coord.Signal, leases coord.Leases) store.Store {
				return urdrsql.New(db, postgres.Dialect, options(signal, leases)...)
			},
			Lapse: func() { lapse(t, db) },
		}
	})
}
