// Package mysqltest gives each test its own empty MySQL database, for
// testing an application's projections, reactors and queries against the
// real thing. The server is the one URDR_TEST_MYSQL_URL names, or else a
// mysqld that the test binary starts from the one on PATH (urdr's
// mise.toml has it), on a data directory it throws away, and that ends
// with it. Each DSN creates a database on the server and drops it when
// the test ends, so tests can run in parallel. The application's SQL
// must then be MySQL's.
package mysqltest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/mashiro/urdr/mysql"
	"github.com/mashiro/urdr/store/sqlstore"
)

// EnvURL names the variable holding the data source name of the server,
// as github.com/go-sql-driver/mysql reads it, for an account that may
// create databases: root:secret@tcp(127.0.0.1:3306)/.
const EnvURL = "URDR_TEST_MYSQL_URL"

// server returns the data source name of the server, without a database.
var server = sync.OnceValues(func() (*driver.Config, error) {
	dsn := os.Getenv(EnvURL)
	if dsn == "" {
		var err error
		if dsn, err = startMysqld(); err != nil {
			return nil, err
		}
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

// watch runs mysqld ("$@") on the data directory $0 until its standard
// input is closed, which happens when the test binary exits, however it
// exits; then it stops the server and removes the directory.
const watch = `"$@" & pid=$!
cat >/dev/null
kill -9 "$pid" 2>/dev/null
wait "$pid" 2>/dev/null
rm -rf "$0"`

// startMysqld initializes a data directory and starts mysqld on it,
// listening on a socket in it, and returns the server's data source name
// once it accepts connections.
func startMysqld() (string, error) {
	path, err := exec.LookPath("mysqld")
	if err != nil {
		return "", fmt.Errorf("%s is not set and mysqld is not on PATH: install MySQL (urdr's mise.toml has it) or point %s at a MySQL server", EnvURL, EnvURL)
	}
	// Short, since a socket's path is at most about 100 bytes.
	dir, err := os.MkdirTemp("", "urdr-mysql-")
	if err != nil {
		return "", err
	}
	env, err := environ(dir)
	if err != nil {
		return "", err
	}
	data, socket := filepath.Join(dir, "data"), filepath.Join(dir, "mysql.sock")
	args := []string{"--no-defaults", "--datadir=" + data}
	if u, err := user.Current(); err == nil && u.Uid == "0" {
		// mysqld refuses to run as root unless told to.
		args = append(args, "--user=root")
	}
	initialize := exec.Command(path, append(args, "--initialize-insecure")...)
	initialize.Env = env
	if out, err := initialize.CombinedOutput(); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("mysqld --initialize-insecure: %w\n%s", err, out)
	}
	// The data is thrown away, so nothing needs to reach the disk, and
	// parallel tests open more connections than the default 151.
	args = append(args, "--socket="+socket, "--skip-networking", "--mysqlx=OFF", "--pid-file="+filepath.Join(dir, "mysqld.pid"),
		"--log-error="+filepath.Join(dir, "error.log"), "--skip-log-bin", "--innodb-flush-log-at-trx-commit=0",
		"--innodb-doublewrite=OFF", "--innodb-flush-method=nosync", "--performance-schema=OFF", "--max-connections=2000")
	cmd := exec.Command("sh", append([]string{"-c", watch, dir, path}, args...)...)
	cmd.Env = env
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("start mysqld: %w", err)
	}
	// Waiting keeps cmd, and with it the stdin pipe, from being collected
	// and closed before the test binary exits.
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	dsn := "root@unix(" + socket + ")/"
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		_ = stdin.Close()
		return "", err
	}
	defer func() { _ = db.Close() }()
	deadline := time.Now().Add(time.Minute)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := db.PingContext(ctx)
		cancel()
		if err == nil {
			return dsn, nil
		}
		select {
		case werr := <-exited:
			log, _ := os.ReadFile(filepath.Join(dir, "error.log"))
			return "", fmt.Errorf("mysqld did not start: %w\n%s", errors.Join(err, werr), log)
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			_ = stdin.Close()
			return "", fmt.Errorf("mysqld accepted no connection within a minute: %w", err)
		}
	}
}

// environ returns the environment to run mysqld in. Oracle's builds for
// Linux load libaio.so.1, which Debian and Ubuntu name libaio.so.1t64
// since 2024 (the package libaio1t64): when only that one is installed,
// the directory gets a link to it under the old name and comes first in
// LD_LIBRARY_PATH.
func environ(dir string) ([]string, error) {
	env := os.Environ()
	if runtime.GOOS != "linux" {
		return env, nil
	}
	var renamed string
	for _, lib := range []string{"/lib", "/usr/lib", "/lib64", "/usr/lib64"} {
		if found, _ := filepath.Glob(filepath.Join(lib, "libaio.so.1")); len(found) > 0 {
			return env, nil
		}
		if found, _ := filepath.Glob(filepath.Join(lib, "*-linux-gnu", "libaio.so.1")); len(found) > 0 {
			return env, nil
		}
		for _, pattern := range []string{filepath.Join(lib, "libaio.so.1t64"), filepath.Join(lib, "*-linux-gnu", "libaio.so.1t64")} {
			if found, _ := filepath.Glob(pattern); len(found) > 0 && renamed == "" {
				renamed = found[0]
			}
		}
	}
	if renamed == "" {
		// Not found where it is looked for here: mysqld says so if it is
		// missing.
		return env, nil
	}
	libs := filepath.Join(dir, "lib")
	if err := os.MkdirAll(libs, 0o755); err != nil {
		return nil, err
	}
	if err := os.Symlink(renamed, filepath.Join(libs, "libaio.so.1")); err != nil {
		return nil, err
	}
	path := libs
	if old := os.Getenv("LD_LIBRARY_PATH"); old != "" {
		path += string(os.PathListSeparator) + old
	}
	return append(env, "LD_LIBRARY_PATH="+path), nil
}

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
func Open(t testing.TB, opts ...sqlstore.Option) *mysql.Store {
	t.Helper()
	return OpenDSN(t, DSN(t), opts...)
}

// OpenDSN returns a Store on the database the data source name names,
// which is closed when the test ends.
func OpenDSN(t testing.TB, dsn string, opts ...sqlstore.Option) *mysql.Store {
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
