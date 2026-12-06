package postgres_test

import (
	"testing"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/store/storetest"
)

// The adapter does what store.Store asks, with its own Signal (LISTEN
// and NOTIFY) and Leases (advisory locks) and with ones that fail.
func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Database {
		pool := postgrestest.Pool(t, postgrestest.MaxConns(32))
		return storetest.Database{
			Open: func() store.Store { return postgres.New(pool) },
			OpenWith: func(signal coord.Signal, leases coord.Leases) store.Store {
				var opts []postgres.Option
				if signal != nil {
					opts = append(opts, postgres.WithSignal(signal))
				}
				if leases != nil {
					opts = append(opts, postgres.WithLeases(leases))
				}
				return postgres.New(pool, opts...)
			},
			Lapse: func() {
				for _, q := range []string{
					`UPDATE urdr_schedule SET retry_at = now() - interval '1 second' WHERE retry_at IS NOT NULL`,
					`UPDATE urdr_requests SET claimed_until = now() - interval '1 second' WHERE claimed_until IS NOT NULL`,
				} {
					if _, err := pool.Exec(t.Context(), q); err != nil {
						t.Fatal(err)
					}
				}
			},
		}
	})
}
