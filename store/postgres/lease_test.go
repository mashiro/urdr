package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The clock of a lease is that of the database, so the test moves the times
// of the grant instead.
func TestExpiredGrants(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckExpiredGrants(t, c, func(d time.Duration) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE urdr_grants SET issued_at=issued_at-$1::interval,expires_at=expires_at-$1::interval`, d); err != nil {
			t.Fatal(err)
		}
	})
}
