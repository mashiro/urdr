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

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"
)

// dbSem bounds the number of tests with test databases at a time per test
// binary so parallel tests do not overwhelm a single-node PostgreSQL
// container with hundreds of concurrent DDL schema-change jobs. A test
// takes one place for all its databases: one that waited for a place for
// its second database while it held its first would wait for ever beside
// as many others that do.
var dbSem = make(chan struct{}, 4)

// holding counts the databases of each test that has a place in dbSem.
var (
	holdingMu sync.Mutex
	holding   = map[testing.TB]int{}
)

// hold takes a place in dbSem for t unless t has one, and counts a
// database of t.
func hold(t testing.TB) {
	holdingMu.Lock()
	n := holding[t]
	if n > 0 {
		holding[t] = n + 1
	}
	holdingMu.Unlock()
	if n > 0 {
		return
	}
	dbSem <- struct{}{}
	holdingMu.Lock()
	holding[t]++
	first := holding[t] == 1
	holdingMu.Unlock()
	if !first {
		// Another goroutine of the test took its place meanwhile.
		<-dbSem
	}
}

// unhold counts a database of t less, and gives up t's place with its
// last one.
func unhold(t testing.TB) {
	holdingMu.Lock()
	holding[t]--
	last := holding[t] == 0
	if last {
		delete(holding, t)
	}
	holdingMu.Unlock()
	if last {
		<-dbSem
	}
}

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

	// This can end the test, so take a place only afterwards.
	adminPool := getAdminPool(t, baseURL)
	hold(t)
	released := false
	release := func() {
		if !released {
			released = true
			unhold(t)
		}
	}

	ctx := context.Background()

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

// Open creates a fresh PostgreSQL Cell with the given options and closes it after the test.
func Open(t testing.TB, opts ...postgres.Option) urdr.Cell {
	t.Helper()
	c, err := postgres.NewCell(t.Context(), Pool(t), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c
}
