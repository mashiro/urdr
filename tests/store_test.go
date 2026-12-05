package urdr_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/postgres"
	"github.com/mashiro/urdr/redisstore"
	"github.com/mashiro/urdr/redisstore/redistest"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlstore"
)

// storeKind is the store the tests run on (URDR_TEST_STORE): sqlite,
// sqlstore-postgres or mysql, or empty for the PostgreSQL adapter
// (postgres names it too). With -redis after it (postgres-redis,
// mysql-redis, sqlstore-postgres-redis), the stores take their Signal
// and Leases from redisstore: see components.
func storeKind() string {
	kind := strings.TrimSuffix(os.Getenv("URDR_TEST_STORE"), "-redis")
	if kind == "postgres" {
		return ""
	}
	return kind
}

// onRedis reports whether the tests' stores take their Signal and Leases
// from redisstore.
func onRedis() bool { return strings.HasSuffix(os.Getenv("URDR_TEST_STORE"), "-redis") }

// Variables that tell a child process (the crash tests') the Redis
// prefix of the test that started it; the server is redistest.EnvURL's.
const envRedisPrefix = "URDR_TEST_REDIS_PREFIX"

// components makes the Signal and Leases of each store a test opens:
// both nil for the adapter's own.
type components func() (store.Signal, store.Leases)

// own is the adapter's own Signal and Leases.
func own() (store.Signal, store.Leases) { return nil, nil }

// testComponents returns the components of the test's stores, as
// URDR_TEST_STORE says: redisstore's on a prefix of the test's own, each
// store with a Signal of its own as each process has, or the adapter's.
func testComponents(t testing.TB) components {
	t.Helper()
	if !onRedis() {
		return own
	}
	return redisComponents(redistest.Client(t), redistest.Prefix(t))
}

// redisComponents returns redisstore's components on the prefix. The
// leases last 2 seconds without their holder, not the default 15: a
// process the crash tests kill leaves its leases to run out, and the
// tests wait 10 seconds for the next process's work.
func redisComponents(c redis.UniversalClient, prefix string) components {
	return func() (store.Signal, store.Leases) {
		p := redisstore.WithPrefix(prefix)
		return redisstore.Signal(c, p), redisstore.Leases(c, p, redisstore.WithTTL(2*time.Second))
	}
}

// postgres returns the PostgreSQL adapter's options for the components.
func (c components) postgres() []postgres.Option {
	var opts []postgres.Option
	signal, leases := c()
	if signal != nil {
		opts = append(opts, postgres.WithSignal(signal))
	}
	if leases != nil {
		opts = append(opts, postgres.WithLeases(leases))
	}
	return opts
}

// sqlstore returns the default adapter's options for the components.
func (c components) sqlstore() []sqlstore.Option {
	var opts []sqlstore.Option
	signal, leases := c()
	if signal != nil {
		opts = append(opts, sqlstore.WithSignal(signal))
	}
	if leases != nil {
		opts = append(opts, sqlstore.WithLeases(leases))
	}
	return opts
}

// onSQLite reports whether the tests run on the SQLite adapter.
func onSQLite() bool { return storeKind() == "sqlite" }

// onDefault reports whether the tests run on the default adapter
// (store/sqlstore), on PostgreSQL or MySQL.
func onDefault() bool { return storeKind() == "sqlstore-postgres" || storeKind() == "mysql" }

// onMySQL reports whether the tests run on MySQL.
func onMySQL() bool { return storeKind() == "mysql" }

// microTimes reports whether urdr's tables hold times as Unix
// microseconds, as SQLite's and the default adapter's do.
func microTimes() bool { return onSQLite() || onDefault() }

// keyColumn is the column of urdr_commands and urdr_schedule that holds
// the command's key.
func keyColumn() string {
	if onDefault() {
		return "command_key"
	}
	return "key"
}
