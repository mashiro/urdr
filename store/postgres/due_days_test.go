package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// PostgreSQL gives the time until a command days away as an interval with
// days in it.
func TestDueTellsADelayOfDays(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Schedule(ctx, store.Scheduled{Key: "far", Command: "run", Data: []byte("x"), Due: time.Now().Add(72 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	due, next, err := s.Due(ctx, 10)
	if err != nil || len(due) != 0 || next < 71*time.Hour || next > 73*time.Hour {
		t.Fatalf("Due = %d commands, next %v, %v; want none and about 72h", len(due), next, err)
	}
}
