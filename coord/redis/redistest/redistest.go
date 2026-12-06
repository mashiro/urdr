// Package redistest gives tests a Redis, for testing with coord/redis
// against the real thing. The server is the one URDR_TEST_REDIS_URL
// names, or else a redis-server that the test binary starts from the one
// on PATH, keeping nothing on disk, and that ends with it. Tests share
// the server, so each takes a prefix of its own (Prefix) and can run in
// parallel.
package redistest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// EnvURL names the variable holding the URL of the server, as
// redis.ParseURL reads it: redis://127.0.0.1:6379/0.
const EnvURL = "URDR_TEST_REDIS_URL"

// server returns the options of connections to the server.
var server = sync.OnceValues(func() (*redis.Options, error) {
	url := os.Getenv(EnvURL)
	if url == "" {
		var err error
		if url, err = startRedis(); err != nil {
			return nil, err
		}
	}
	return redis.ParseURL(url)
})

// watch runs redis-server ("$@") in the directory $0 until its standard
// input is closed, which happens when the test binary exits, however it
// exits; then it stops the server and removes the directory.
const watch = `"$@" & pid=$!
cat >/dev/null
kill -9 "$pid" 2>/dev/null
wait "$pid" 2>/dev/null
rm -rf "$0"`

// startRedis starts redis-server listening on a socket in a directory of
// its own, and returns the server's URL once it accepts connections.
func startRedis() (string, error) {
	path, err := exec.LookPath("redis-server")
	if err != nil {
		return "", fmt.Errorf("%s is not set and redis-server is not on PATH: install Redis (mise install redis) or point %s at a Redis server", EnvURL, EnvURL)
	}
	// Short, since a socket's path is at most about 100 bytes.
	dir, err := os.MkdirTemp("", "urdr-redis-")
	if err != nil {
		return "", err
	}
	socket := filepath.Join(dir, "redis.sock")
	// No TCP port, and nothing written to disk: the data is thrown away.
	cmd := exec.Command("sh", "-c", watch, dir, path, "--port", "0", "--unixsocket", socket,
		"--save", "", "--appendonly", "no", "--dir", dir, "--logfile", filepath.Join(dir, "redis.log"))
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("start redis-server: %w", err)
	}
	// Waiting keeps cmd, and with it the stdin pipe, from being collected
	// and closed before the test binary exits.
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	url := "unix://" + socket
	c := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	defer func() { _ = c.Close() }()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.Ping(ctx).Err()
		cancel()
		if err == nil {
			return url, nil
		}
		select {
		case werr := <-exited:
			log, _ := os.ReadFile(filepath.Join(dir, "redis.log"))
			return "", fmt.Errorf("redis-server did not start: %w\n%s", errors.Join(err, werr), log)
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			_ = stdin.Close()
			return "", fmt.Errorf("redis-server accepted no connection within 30 seconds: %w", err)
		}
	}
}

// Available reports whether there is a server to test against: EnvURL
// is set, or redis-server is on PATH. coord/redis's own tests skip
// without one, so that go test ./... needs no Redis; Client fails.
func Available() bool {
	if os.Getenv(EnvURL) != "" {
		return true
	}
	_, err := exec.LookPath("redis-server")
	return err == nil
}

// Client returns a client of the server, which is closed when the test
// ends.
func Client(t testing.TB) *redis.Client {
	t.Helper()
	opts, err := server()
	if err != nil {
		t.Fatal(err)
	}
	o := *opts
	c := redis.NewClient(&o)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// URL returns the server's URL, for a process the test starts: with
// EnvURL set to it, that process's redistest uses the same server.
func URL(t testing.TB) string {
	t.Helper()
	opts, err := server()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Network == "unix" {
		return "unix://" + opts.Addr
	}
	if url := os.Getenv(EnvURL); url != "" {
		return url
	}
	return "redis://" + opts.Addr
}

// Prefix returns a prefix for the test's channel and keys that no other
// test has, for coord/redis's WithPrefix.
func Prefix(t testing.TB) string {
	t.Helper()
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "urdr_test_" + hex.EncodeToString(b)
}
