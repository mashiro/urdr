// Package pgtest gives each test its own PostgreSQL database with urdr's
// schema, for testing an application's projections, reactors and queries
// against the real thing. The server is the one whose admin database
// URDR_TEST_DATABASE_URL names, or else a pgmem server
// (github.com/shibukawa/pgmem, PostgreSQL running in memory) that the
// test binary starts from the pgmem command on PATH and that ends with it.
// Each Pool creates a database on the server and drops it when the test
// ends, so tests can run in parallel. The template database the schema is
// copied from, urdr_test_template_ and the start of the schema's digest,
// stays on the server, one for each version of the schema; it is marked as
// a template, so dropping it takes ALTER DATABASE ... IS_TEMPLATE false
// first.
package pgtest

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/postgres"
)

// EnvURL names the variable holding the URL of the server's admin database.
const EnvURL = "URDR_TEST_DATABASE_URL"

// server returns the URL of the server's admin database.
var server = sync.OnceValues(func() (string, error) {
	if u := os.Getenv(EnvURL); u != "" {
		return u, nil
	}
	return startPgmem()
})

var admin = sync.OnceValues(func() (*pgxpool.Pool, error) {
	u, err := server()
	if err != nil {
		return nil, err
	}
	return pgxpool.New(context.Background(), u)
})

// startPgmem starts a pgmem server and returns the URL it prints when it
// accepts connections.
func startPgmem() (string, error) {
	path, err := exec.LookPath("pgmem")
	if err != nil {
		return "", fmt.Errorf("%s is not set and pgmem is not on PATH: install pgmem (urdr's mise.toml has it) or point %s at a PostgreSQL server's admin database", EnvURL, EnvURL)
	}
	// Parallel tests open more connections than the default 100. The data
	// is thrown away, so nothing needs to reach the disk.
	cmd := exec.Command(path, "-params", "max_connections=500,fsync=off")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start pgmem: %w", err)
	}
	type result struct {
		line []byte
		err  error
	}
	read := make(chan result, 1)
	go func() {
		line, err := bufio.NewReader(stdout).ReadBytes('\n')
		read <- result{line, err}
	}()
	var ready struct {
		Event   string `json:"event"`
		Message string `json:"message"`
		DSN     string `json:"dsn"`
	}
	select {
	case r := <-read:
		err = r.err
		if err == nil {
			err = json.Unmarshal(r.line, &ready)
		}
		switch {
		case err != nil:
		case ready.Event == "fatal":
			err = errors.New(ready.Message)
		case ready.Event != "ready" || ready.DSN == "":
			err = fmt.Errorf("unexpected first line %q", r.line)
		}
	case <-time.After(time.Minute):
		err = errors.New("no ready line within a minute")
		_ = cmd.Process.Kill()
	}
	if err != nil {
		_ = stdin.Close()
		return "", errors.Join(fmt.Errorf("pgmem did not start: %w", err), cmd.Wait())
	}
	// pgmem exits when its stdin is closed, which happens when the test
	// binary exits, however it exits. Waiting keeps cmd, and with it the
	// stdin pipe, from being collected and closed before then.
	go func() { _ = cmd.Wait() }()
	return ready.DSN, nil
}

// Option configures a Pool.
type Option func(*config)

type config struct {
	pool  *pgxpool.Config
	empty bool
}

// MaxConns sets how many connections the pool opens (8 by default). An
// App's Run takes some for itself (App.Run logs a warning when the pool is
// too small): a test running reactors in partitions, or several Apps on
// one pool, needs more.
func MaxConns(n int32) Option {
	return func(c *config) { c.pool.MaxConns = n }
}

// Empty makes Pool create an empty database, without urdr's schema, for a
// test of migrating one.
func Empty() Option {
	return func(c *config) { c.empty = true }
}

// Pool creates a database for the test and drops it when the test ends.
// The database has urdr's schema, copied from a template database, so
// that migrating it leaves urdr's tables as they are and only adds the
// application's.
func Pool(t testing.TB, opts ...Option) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	adm, err := admin()
	if err != nil {
		t.Fatal(err)
	}
	u, err := server()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	// go test runs packages in parallel, each with parallel tests.
	cfg.MaxConns = 8
	c := config{pool: cfg}
	for _, opt := range opts {
		opt(&c)
	}
	from := ""
	if !c.empty {
		if from, err = template(); err != nil {
			t.Fatal(err)
		}
	}
	name, err := create(ctx, adm, from)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := drop(ctx, adm, name); err != nil {
			t.Error(err)
		}
	})
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// template returns the name of a database with urdr's schema and nothing
// else, for Pool to copy: copying it is quicker than running the schema in
// each test's database. The test binary migrates a database of its own
// once and renames it to a name with the schema's digest, unless a test
// binary running earlier or at the same time did so first, so the server
// keeps one such database for each version of the schema.
var template = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	adm, err := admin()
	if err != nil {
		return "", err
	}
	name, err := create(ctx, adm, "")
	if err != nil {
		return "", err
	}
	digest, err := migrate(ctx, name)
	if err != nil {
		return "", errors.Join(err, drop(ctx, adm, name))
	}
	tmpl := "urdr_test_template_" + digest[:16]
	_, err = adm.Exec(ctx, "ALTER DATABASE "+name+" RENAME TO "+tmpl)
	if pgErr := new(pgconn.PgError); errors.As(err, &pgErr) && pgErr.Code == "42P04" { // duplicate_database
		// The template is there all the same; a copy left behind is only
		// clutter.
		_ = drop(ctx, adm, name)
		return tmpl, nil
	}
	if err != nil {
		return "", errors.Join(err, drop(ctx, adm, name))
	}
	// Any role may copy a template, and no session may connect to it, which
	// would make copying it fail.
	if _, err := adm.Exec(ctx, "ALTER DATABASE "+tmpl+" WITH IS_TEMPLATE true ALLOW_CONNECTIONS false"); err != nil {
		return "", err
	}
	return tmpl, nil
})

// migrate runs urdr's schema in the database and returns the schema's
// digest, closing its connections so that the database can be copied.
func migrate(ctx context.Context, name string) (string, error) {
	u, err := server()
	if err != nil {
		return "", err
	}
	cfg, err := pgxpool.ParseConfig(u)
	if err != nil {
		return "", err
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return "", err
	}
	defer pool.Close()
	if err := postgres.New(pool).Migrate(ctx, nil); err != nil {
		return "", err
	}
	var digest string
	err = pool.QueryRow(ctx, `SELECT digest FROM urdr_schema`).Scan(&digest)
	return digest, err
}

// create creates a database with a new name, copied from the database
// named from unless that is empty.
func create(ctx context.Context, adm *pgxpool.Pool, from string) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	name := "urdr_test_" + hex.EncodeToString(b)
	q := "CREATE DATABASE " + name
	if from != "" {
		q += " TEMPLATE " + from
	}
	_, err := adm.Exec(ctx, q)
	return name, err
}

func drop(ctx context.Context, adm *pgxpool.Pool, name string) error {
	_, err := adm.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	return err
}
