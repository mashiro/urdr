package postgres_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// aheadPool opens a new database whose clock_timestamp a test can put ahead.
// The function reads the lead from a sequence, whose value no snapshot hides.
func aheadPool(t *testing.T) (*pgxpool.Pool, func(time.Duration)) {
	t.Helper()
	base := postgrestest.Pool(t)
	if _, err := base.Exec(t.Context(), `CREATE SCHEMA test_clock;
CREATE SEQUENCE test_clock.ahead MINVALUE 0 START 0;
CREATE FUNCTION test_clock.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS
 'SELECT pg_catalog.clock_timestamp() + (SELECT last_value FROM test_clock.ahead) * interval ''1 second'''`); err != nil {
		t.Fatal(err)
	}
	cfg := base.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = "test_clock, public, pg_catalog"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, func(d time.Duration) {
		if _, err := base.Exec(t.Context(), `SELECT setval('test_clock.ahead', $1)`, int64(d/time.Second)); err != nil {
			t.Error(err)
		}
	}
}

func TestTimeMakesACellForget(t *testing.T) {
	t.Parallel()
	celltest.RunClock(t, func(t *testing.T, clock func() time.Time) celltest.Clocked {
		pool, ahead := aheadPool(t)
		c, err := postgres.NewClockedCell(t.Context(), pool, clock)
		if err != nil {
			t.Fatal(err)
		}
		return celltest.Clocked{Cell: c, Ahead: ahead}
	})
}
