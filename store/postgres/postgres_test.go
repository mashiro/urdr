package postgres_test

import (
	"testing"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Fresh concurrent deployments must serialize DDL, not race pg_catalog inserts.
func TestConcurrentFreshMigration(t *testing.T) {
	pool := postgrestest.Pool(t, 16)
	start := make(chan struct{})
	results := make(chan error, 8)
	for range 8 {
		go func() {
			<-start
			results <- postgres.NewTestDatabase(pool).Migrate(t.Context())
		}()
	}
	close(start)
	for range 8 {
		if err := <-results; err != nil {
			t.Errorf("concurrent migration: %v", err)
		}
	}
}
