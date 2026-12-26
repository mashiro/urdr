package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestARemovedHandlerFindsWhatItSent(t *testing.T) {
	t.Parallel()
	celltest.RunRemovedHandler(t, func(t *testing.T) celltest.ExpiringCell {
		pool := postgrestest.Pool(t)
		c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(2), postgres.WithOutcomeRetention(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return celltest.ExpiringCell{Cell: c, Expire: func() {
			t.Helper()
			if _, err := pool.Exec(t.Context(), `UPDATE urdr_commands SET expires_at = now() - interval '61 seconds' WHERE processing_id IS NOT NULL`); err != nil {
				t.Fatal(err)
			}
			if _, err := postgres.PurgeEffects(t.Context(), c); err != nil {
				t.Fatal(err)
			}
		}, Lose: func(name string) {
			t.Helper()
			if _, err := pool.Exec(t.Context(), `DELETE FROM urdr_grants WHERE name = $1`, name); err != nil {
				t.Fatal(err)
			}
		}}
	})
}
