package main

import (
	"bufio"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mashiro/urdr/sqlite/sqlitetest"
)

// sqliteDatabase returns the path of a migrated SQLite database.
func sqliteDatabase(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "urdr.db")
	if err := sqlitetest.Open(t, path).Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAdminServesTheDatabaseUntilInterrupted(t *testing.T) {
	t.Parallel()
	path := sqliteDatabase(t)
	ctx, interrupt := context.WithCancel(t.Context())
	r, w := io.Pipe()
	exited := make(chan int, 1)
	go func() {
		code := run(ctx, []string{"admin", "--db", "sqlite:" + path, "--listen", "127.0.0.1:0"}, io.Discard, w)
		_ = w.Close()
		exited <- code
	}()
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, r) }()
	addr, ok := strings.CutPrefix(strings.TrimSpace(line), "urdr: serving AdminService at ")
	if !ok {
		t.Fatalf("stderr = %q, want the address served", line)
	}

	code, stdout, stderr := urdr(t, "--addr", addr, "status")
	if code != 0 {
		t.Fatalf("status: exit code %d: %s", code, stderr)
	}
	if !strings.Contains(stdout, "scheduled commands overdue: 0") {
		t.Errorf("status stdout = %q", stdout)
	}

	interrupt()
	if code := <-exited; code != 0 {
		t.Errorf("admin exit code = %d, want 0", code)
	}
}

func TestAdminWantsTheHostsOfAnAddressNotLoopback(t *testing.T) {
	t.Parallel()
	code, _, stderr := urdr(t, "admin", "--db", "sqlite:"+sqliteDatabase(t), "--listen", "0.0.0.0:0")
	if code == 0 || !strings.Contains(stderr, "--allow-host") {
		t.Errorf("exit code %d, stderr %q; want an error naming --allow-host", code, stderr)
	}
}

func TestAdminCreatesNoDatabase(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "missing.db")
	code, _, stderr := urdr(t, "admin", "--db", "sqlite:"+path, "--listen", "127.0.0.1:0")
	if code == 0 {
		t.Errorf("exit code 0, want an error; stderr %q", stderr)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the database file exists: %v", err)
	}
}

func TestAdminRefusesAnotherDatabaseURL(t *testing.T) {
	t.Parallel()
	code, _, stderr := urdr(t, "admin", "--db", "mysql://localhost/app")
	if code == 0 || !strings.Contains(stderr, "want postgres://... or sqlite:<path>") {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
}
