// Package postgrestest gives each test its own empty PostgreSQL database,
// for testing an application's projections, reactors and queries against
// the real thing. The server is the one whose admin database
// URDR_TEST_POSTGRES_URL names.
// Each Pool creates a database on the server and drops it when the test
// ends, so tests can run in parallel.
package postgrestest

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
const EnvURL = "URDR_TEST_POSTGRES_URL"

var admin = sync.OnceValues(func() (*pgxpool.Pool, error) {
	url := os.Getenv(EnvURL)
	if url == "" {
		return nil, fmt.Errorf("set %s to the test server admin URL", EnvURL)
	}
	return pgxpool.New(context.Background(), url)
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
	cfg := adm.Config()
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
