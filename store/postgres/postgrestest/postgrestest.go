// Package postgrestest creates an isolated PostgreSQL database per test.
package postgrestest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store/postgres"
)

// dbSem bounds the number of simultaneously active test databases per test
// binary so parallel tests do not overwhelm a single-node PostgreSQL
// container with hundreds of concurrent DDL schema-change jobs.
var dbSem = make(chan struct{}, 4)

var (
	adminMu    sync.Mutex
	adminPools = map[string]*pgxpool.Pool{}
)

func getAdminPool(t testing.TB, baseURL string) *pgxpool.Pool {
	t.Helper()
	adminMu.Lock()
	defer adminMu.Unlock()
	if p, ok := adminPools[baseURL]; ok {
		return p
	}
	cfg, err := pgxpool.ParseConfig(baseURL)
	if err != nil {
		t.Fatalf("postgrestest: parse admin url: %v", err)
	}
	cfg.MaxConns = 4
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgrestest: connect admin: %v", err)
	}
	adminPools[baseURL] = p
	return p
}

// URL returns the PostgreSQL test URL from URDR_TEST_POSTGRES_URL, skipping
// the test if it is unset.
func URL(t testing.TB) string {
	t.Helper()
	raw := os.Getenv("URDR_TEST_POSTGRES_URL")
	if raw == "" {
		t.Skip("URDR_TEST_POSTGRES_URL is not set; run with mise run test or scripts/with-test-db postgres -- go test ...")
	}
	return raw
}

// Pool creates a fresh PostgreSQL database for t and returns a connected
// *pgxpool.Pool whose database is dropped in t.Cleanup.
func Pool(t testing.TB, maxConns ...int32) *pgxpool.Pool {
	t.Helper()
	baseURL := URL(t)

	dbSem <- struct{}{}
	released := false
	release := func() {
		if !released {
			released = true
			<-dbSem
		}
	}

	ctx := context.Background()
	adminPool := getAdminPool(t, baseURL)

	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		release()
		t.Fatalf("postgrestest: rand: %v", err)
	}
	dbName := "urdr_test_" + hex.EncodeToString(suffix[:])
	if _, err := adminPool.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s", dbName)); err != nil {
		release()
		t.Fatalf("postgrestest: create database %s: %v", dbName, err)
	}

	u, err := url.Parse(baseURL)
	if err != nil {
		release()
		t.Fatalf("postgrestest: parse url: %v", err)
	}
	u.Path = "/" + dbName
	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		release()
		t.Fatalf("postgrestest: parse pool config: %v", err)
	}
	if len(maxConns) > 0 && maxConns[0] > 0 {
		cfg.MaxConns = maxConns[0]
	} else {
		cfg.MaxConns = 12
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		release()
		t.Fatalf("postgrestest: connect %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", dbName))
		release()
	})
	return pool
}

// Open creates a fresh PostgreSQL database, migrates urdr's schema, and
// returns a ready *postgres.Store.
func Open(t testing.TB, opts ...postgres.Option) *postgres.Store {
	t.Helper()
	pool := Pool(t)
	s := postgres.New(pool, opts...)
	if err := s.Migrate(context.Background(), nil); err != nil {
		t.Fatalf("postgrestest: migrate: %v", err)
	}
	return s
}
