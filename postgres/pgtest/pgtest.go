// Package pgtest gives each test its own empty PostgreSQL database, for
// testing an application's projections, reactors and queries against the
// real thing. Point URDR_TEST_DATABASE_URL at a server's admin database
// (urdr's own `mise run test` starts one): each Pool creates a database on
// it and drops it when the test ends, so tests can run in parallel.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvURL names the variable holding the URL of the server's admin database.
const EnvURL = "URDR_TEST_DATABASE_URL"

var admin = sync.OnceValues(func() (*pgxpool.Pool, error) {
	u := os.Getenv(EnvURL)
	if u == "" {
		return nil, fmt.Errorf("%s is not set: point it at a PostgreSQL server's admin database", EnvURL)
	}
	return pgxpool.New(context.Background(), u)
})

// Option configures a Pool.
type Option func(*pgxpool.Config)

// MaxConns sets how many connections the pool opens (8 by default). An
// App's Run takes some for itself (App.Run logs a warning when the pool is
// too small): a test running reactors in partitions, or several Apps on
// one pool, needs more.
func MaxConns(n int32) Option {
	return func(c *pgxpool.Config) { c.MaxConns = n }
}

// Pool creates an empty database for the test and drops it when the test
// ends.
func Pool(t testing.TB, opts ...Option) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	adm, err := admin()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	name := "urdr_test_" + hex.EncodeToString(b)
	if _, err := adm.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(os.Getenv(EnvURL))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	// go test runs packages in parallel, each with parallel tests.
	cfg.MaxConns = 8
	for _, opt := range opts {
		opt(cfg)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if _, err := adm.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	return pool
}
