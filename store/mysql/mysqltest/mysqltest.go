// Package mysqltest gives each test its own empty MySQL database, for
// testing an application's projections, reactors and queries against the
// server named by URDR_TEST_MYSQL_URL. Each DSN creates a database and
// drops it when the test ends, so tests can run in parallel.
package mysqltest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	driver "github.com/go-sql-driver/mysql"

	"github.com/mashiro/urdr/store/mysql"
)

// EnvURL names the variable holding the data source name of the server,
// as github.com/go-sql-driver/mysql reads it, for an account that may
// create databases: root:secret@tcp(127.0.0.1:3306)/.
const EnvURL = "URDR_TEST_MYSQL_URL"

// server returns the data source name of the server, without a database.
var server = sync.OnceValues(func() (*driver.Config, error) {
	dsn := os.Getenv(EnvURL)
	if dsn == "" {
		return nil, fmt.Errorf("set %s to the test server DSN", EnvURL)
	}
	return driver.ParseDSN(dsn)
})

var admin = sync.OnceValues(func() (*sql.DB, error) {
	cfg, err := server()
	if err != nil {
		return nil, err
	}
	c, err := driver.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(4)
	return db, nil
})

// DSN creates an empty database for the test, drops it when the test
// ends, with the databases its projections were rebuilt in, and returns
// its data source name.
func DSN(t testing.TB) string {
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
	t.Cleanup(func() {
		// With the databases a rebuild that did not end left beside it.
		drop := []string{name}
		prefix := mysql.RebuildPrefix(name)
		rows, err := adm.QueryContext(ctx, `SELECT schema_name FROM information_schema.schemata WHERE LEFT(schema_name, ?) = ?`, len(prefix), prefix)
		if err != nil {
			t.Error(err)
		} else {
			for rows.Next() {
				var beside string
				if err := rows.Scan(&beside); err != nil {
					t.Error(err)
					break
				}
				drop = append(drop, beside)
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				t.Error(err)
			}
		}
		for _, database := range drop {
			if _, err := adm.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+database+"`"); err != nil {
				t.Error(err)
			}
		}
	})
	cfg, err := server()
	if err != nil {
		t.Fatal(err)
	}
	cfg = cfg.Clone()
	cfg.DBName = name
	return cfg.FormatDSN()
}

// Open creates an empty database for the test and returns a Store on it,
// which is closed, and the database dropped, when the test ends. Opening
// the data source name of DSN again is how a test plays another process.
func Open(t testing.TB, opts ...mysql.Option) *mysql.Store {
	t.Helper()
	return OpenDSN(t, DSN(t), opts...)
}

// OpenDSN returns a Store on the database the data source name names,
// which is closed when the test ends.
func OpenDSN(t testing.TB, dsn string, opts ...mysql.Option) *mysql.Store {
	t.Helper()
	s, err := mysql.Open(dsn, opts...)
	if err != nil {
		t.Fatal(err)
	}
	// go test runs packages in parallel, each with parallel tests.
	s.DB().SetMaxOpenConns(16)
	t.Cleanup(func() { _ = s.Close() })
	return s
}
