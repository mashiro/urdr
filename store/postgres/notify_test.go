package postgres

import (
	"testing"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The adapter's own Signal, NOTIFY and LISTEN on its database, does what
// package coord asks of one: two Stores on a database are two processes.
func TestOwnSignal(t *testing.T) {
	t.Parallel()
	coordtest.TestSignal(t, func(t *testing.T) (a, b coord.Signal) {
		pool := postgrestest.Pool(t)
		return notifier{pool: pool, db: New(pool).db}, notifier{pool: pool, db: New(pool).db}
	})
}
