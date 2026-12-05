package urdr_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/coord"
	urdrredis "github.com/mashiro/urdr/coord/redis"
	"github.com/mashiro/urdr/coord/redis/redistest"
	"github.com/mashiro/urdr/store/postgres"
	urdrsql "github.com/mashiro/urdr/store/sql"
)

// storeKind is the store the tests run on (URDR_TEST_STORE): sqlite,
// sql-postgres or mysql, or empty for the PostgreSQL adapter
// (postgres names it too). With -redis after it (postgres-redis,
// mysql-redis, sql-postgres-redis), the stores take their Signal
// and Leases from coord/redis: see components.
// It panics on another value, so that a misspelt store does not test
// the PostgreSQL adapter instead.
func storeKind() string {
	kind := strings.TrimSuffix(os.Getenv("URDR_TEST_STORE"), "-redis")
	switch kind {
	case "postgres":
		return ""
	case "", "sqlite", "sql-postgres", "mysql":
		return kind
	}
	panic("URDR_TEST_STORE names no store: " + os.Getenv("URDR_TEST_STORE"))
}

// onRedis reports whether the tests' stores take their Signal and Leases
// from coord/redis.
func onRedis() bool { return strings.HasSuffix(os.Getenv("URDR_TEST_STORE"), "-redis") }

// Variables that tell a child process (the crash tests') the Redis
// prefix of the test that started it; the server is redistest.EnvURL's.
const envRedisPrefix = "URDR_TEST_REDIS_PREFIX"

// components makes the Signal and Leases of each store a test opens:
// both nil for the adapter's own.
type components func() (coord.Signal, coord.Leases)

// own is the adapter's own Signal and Leases.
func own() (coord.Signal, coord.Leases) { return nil, nil }

// testComponents returns the components of the test's stores, as
// URDR_TEST_STORE says: coord/redis's on a prefix of the test's own, each
// store with a Signal of its own as each process has, or the adapter's.
func testComponents(t testing.TB) components {
	t.Helper()
	if !onRedis() {
		return own
	}
	return redisComponents(redistest.Client(t), redistest.Prefix(t))
}

// redisComponents returns coord/redis's components on the prefix. The
// leases last 2 seconds without their holder, not the default 15: a
// process the crash tests kill leaves its leases to run out, and the
// tests wait 10 seconds for the next process's work.
func redisComponents(c redis.UniversalClient, prefix string) components {
	return func() (coord.Signal, coord.Leases) {
		p := urdrredis.WithPrefix(prefix)
		return urdrredis.Signal(c, p), urdrredis.Leases(c, p, urdrredis.WithTTL(2*time.Second))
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

// urdrsql returns the default adapter's options for the components.
func (c components) urdrsql() []urdrsql.Option {
	var opts []urdrsql.Option
	signal, leases := c()
	if signal != nil {
		opts = append(opts, urdrsql.WithSignal(signal))
	}
	if leases != nil {
		opts = append(opts, urdrsql.WithLeases(leases))
	}
	return opts
}

// onSQLite reports whether the tests run on the SQLite adapter.
func onSQLite() bool { return storeKind() == "sqlite" }

// onDefault reports whether the tests run on the default adapter
// (store/sql), on PostgreSQL or MySQL.
func onDefault() bool { return storeKind() == "sql-postgres" || storeKind() == "mysql" }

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
