// Package redistest gives tests a Redis, for testing with publish/redis
// against the real thing. The server is the one URDR_TEST_REDIS_URL
// names. Each test uses its own Prefix so tests can run in parallel.
package redistest

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/redis/go-redis/v9"
)

// EnvURL names the variable holding the URL of the server, as
// redis.ParseURL reads it: redis://127.0.0.1:6379/0.
const EnvURL = "URDR_TEST_REDIS_URL"

// Available reports whether EnvURL names a test server.
func Available() bool {
	return os.Getenv(EnvURL) != ""
}

// Client returns a client of the server, which is closed when the test
// ends.
func Client(t testing.TB) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(URL(t))
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opts)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// URL returns the server's URL, for a process the test starts: with
// EnvURL set to it, that process's redistest uses the same server.
func URL(t testing.TB) string {
	t.Helper()
	url := os.Getenv(EnvURL)
	if url == "" {
		t.Fatalf("set %s to the test server URL", EnvURL)
	}
	return url
}

// Prefix returns a prefix for the test's channel and keys that no other
// test has, for independent message streams.
func Prefix(t testing.TB) string {
	t.Helper()
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "urdr_test_" + hex.EncodeToString(b)
}
