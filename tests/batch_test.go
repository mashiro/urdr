package urdr_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// newSingleShardFixture creates a fixture on a 1-shard PostgreSQL store so
// multi-stream batching tests see events across stream types in one shard
// batch in deterministic order.
func newSingleShardFixture(t *testing.T) *fixture {
	t.Helper()
	pool := postgrestest.Pool(t)
	return newFixtureFor(pool, func() store.Store { return postgres.New(pool, postgres.WithShards(1)) })
}

// oneDeposit is a command's decision of one deposit, on whatever stream
// it runs on.

func oneDeposit(_ Account, _ context.Context, amount int64) ([]*testv1.AccountEvent, error) {
	return urdr.Events(testv1.Deposited_builder{Amount: amount}.AccountEvent()), nil
}
