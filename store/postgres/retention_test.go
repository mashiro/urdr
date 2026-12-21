package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestOutcomeRetention(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	if got := postgres.NewTestDatabase(pool).OutcomeRetention(); got != 0 {
		t.Errorf("default OutcomeRetention = %v, want 0 (forever)", got)
	}
	if got := postgres.NewTestDatabase(pool, postgres.WithOutcomeRetention(time.Hour)).OutcomeRetention(); got != time.Hour {
		t.Errorf("OutcomeRetention = %v, want 1h", got)
	}
}
