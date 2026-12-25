package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// A proposal can reach the Cell without a preceding lookup. An outcome
// still in the table belongs to its prepared request even after expiry.
func TestAPreparedProposalKeepsItsExpiredOutcome(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithOutcomeRetention(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, shape := range celltest.Shapes {
		t.Run(shape.Name, func(t *testing.T) {
			if replayed, err := shape.Commit(ctx, c, shape.Name, time.Now().Add(time.Minute)); err != nil || replayed {
				t.Fatalf("first decision: replayed = %v, %v", replayed, err)
			}
			if _, err := pool.Exec(ctx, "UPDATE urdr_commands SET expires_at=now()-interval '1 second'"); err != nil {
				t.Fatal(err)
			}
			if replayed, err := shape.Commit(ctx, c, shape.Name, time.Now().Add(time.Minute)); err != nil || !replayed {
				t.Fatalf("next decision: replayed = %v, %v", replayed, err)
			}
		})
	}
}
