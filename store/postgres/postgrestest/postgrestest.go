// Package postgrestest gives each test its own empty PostgreSQL database,
// for testing an application's projections, reactors and queries against
// the real thing. The server is the one whose admin database
// URDR_TEST_POSTGRES_URL names, or else a pgmem server
// (github.com/shibukawa/pgmem, PostgreSQL running in memory) that the
// test binary starts from the pgmem command on PATH and that ends with it.
// Each Pool creates a database on the server and drops it when the test
// ends, so tests can run in parallel.
package postgrestest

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

	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvURL names the variable holding the URL of the server's admin database.
const EnvURL = "URDR_TEST_POSTGRES_URL"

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
	u, err := server()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(u)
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
