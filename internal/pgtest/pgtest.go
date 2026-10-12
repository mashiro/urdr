// Package pgtest gives each test its own PostgreSQL database on the server
// that `mise run test` starts.
package pgtest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" driver
)

// EnvURL names the variable holding the URL of the server's admin database.
const EnvURL = "URDR_TEST_DATABASE_URL"

var admin = sync.OnceValues(func() (*sql.DB, error) {
	u := os.Getenv(EnvURL)
	if u == "" {
		return nil, fmt.Errorf("%s is not set; run the tests with `mise run test`", EnvURL)
	}
	return sql.Open("pgx", u)
})

// DB creates an empty database for the test and drops it when the test ends.
func DB(t testing.TB) *sql.DB {
	t.Helper()
	ctx := context.Background()
	adm, err := admin()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	name := "urdr_test_" + hex.EncodeToString(b)
	if _, err := adm.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(os.Getenv(EnvURL))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	// go test runs packages in parallel, each with parallel tests.
	db.SetMaxOpenConns(8)
	t.Cleanup(func() {
		_ = db.Close()
		if _, err := adm.ExecContext(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	return db
}
