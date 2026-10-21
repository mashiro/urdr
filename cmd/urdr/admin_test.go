package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/mashiro/urdr/internal/oidctest"
	"github.com/mashiro/urdr/sqlite/sqlitetest"
)

// sqliteDatabase returns the path of a migrated SQLite database with the
// name in a temporary directory.
func sqliteDatabase(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := sqlitetest.Open(t, path).Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return path
}

// startAdmin runs urdr admin with the arguments (at --listen 127.0.0.1:0
// unless they give one) until the test ends, and returns the address it
// serves at.
func startAdmin(t *testing.T, args ...string) string {
	t.Helper()
	if !slices.Contains(args, "--listen") {
		args = append([]string{"--listen", "127.0.0.1:0"}, args...)
	}
	ctx, interrupt := context.WithCancel(t.Context())
	r, w := io.Pipe()
	exited := make(chan int, 1)
	go func() {
		code := run(ctx, append([]string{"admin"}, args...), io.Discard, w)
		_ = w.Close()
		exited <- code
	}()
	t.Cleanup(func() {
		interrupt()
		if code := <-exited; code != 0 {
			t.Errorf("admin exit code = %d, want 0", code)
		}
	})
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, r) }()
	addr, ok := strings.CutPrefix(strings.TrimSpace(line), "urdr: serving the console and AdminService at ")
	if !ok {
		t.Fatalf("stderr = %q, want the address served", line)
	}
	addr, _, _ = strings.Cut(addr, ", for the hosts ")
	return addr
}

func TestAdminServesTheDatabaseUntilInterrupted(t *testing.T) {
	t.Parallel()
	addr := startAdmin(t, "--db", "sqlite:"+sqliteDatabase(t, "urdr.db"))
	code, stdout, stderr := urdr(t, "--addr", addr, "status")
	if code != 0 {
		t.Fatalf("status: exit code %d: %s", code, stderr)
	}
	if !strings.Contains(stdout, "scheduled commands overdue: 0") {
		t.Errorf("status stdout = %q", stdout)
	}
}

func TestAdminAuthenticatesTheUsersOfTheHtpasswdFiles(t *testing.T) {
	t.Parallel()
	db := "sqlite:" + sqliteDatabase(t, "urdr.db")
	hash, err := bcrypt.GenerateFromPassword([]byte("secret"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	ops := filepath.Join(t.TempDir(), "ops.htpasswd")
	if err := os.WriteFile(ops, []byte("alice:"+string(hash)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--operators", ops}, "give --auth basic"},
		{[]string{"--auth", "basic", "--operators", ops, "--actor", "ops"}, "--actor is not used with --auth basic"},
		{[]string{"--auth", "ldap", "--actor", "ops"}, "--auth ldap: want basic or oidc"},
		{[]string{"--auth", "basic"}, "no user"},
		{[]string{"--oidc-issuer", "https://idp.example.com"}, "give --auth oidc"},
		{[]string{"--oidc-client-secret", "secret"}, "give --auth oidc"},
		{[]string{"--auth", "basic", "--operators", ops, "--oidc-operators", "roles=ops"}, "give --auth oidc"},
		{[]string{"--auth", "oidc", "--operators", ops}, "give --auth basic"},
		{[]string{"--auth", "oidc", "--actor", "ops"}, "--actor is not used with --auth oidc"},
		{[]string{"--auth", "oidc"}, "no issuer"},
	} {
		code, _, stderr := urdr(t, append([]string{"admin", "--db", db, "--listen", "127.0.0.1:0"}, tc.args...)...)
		if code == 0 || !strings.Contains(stderr, tc.want) {
			t.Errorf("%q: exit code %d, stderr %q, want %q", tc.args, code, stderr, tc.want)
		}
	}

	addr := startAdmin(t, "--db", db, "--auth", "basic", "--operators", ops)
	basic := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("alice:secret"))
	if code, _, stderr := urdr(t, "--addr", addr, "-H", basic, "status"); code != 0 {
		t.Errorf("status as alice: exit code %d: %s", code, stderr)
	}
	if code, _, _ := urdr(t, "--addr", addr, "status"); code == 0 {
		t.Error("status without a password succeeded")
	}
}

func TestAdminAuthenticatesWithOIDC(t *testing.T) {
	t.Parallel()
	idp := oidctest.New(t)
	addr := startAdmin(t, "--db", "sqlite:"+sqliteDatabase(t, "urdr.db"), "--auth", "oidc",
		"--oidc-issuer", idp.URL, "--oidc-client-id", idp.ClientID, "--oidc-client-secret", idp.ClientSecret,
		"--oidc-redirect-url", "https://urdr-admin.example.com/oidc/callback", "--oidc-scope", "groups",
		"--oidc-operators", "groups=ops", "--oidc-viewers", "groups=dev")
	for groups, ok := range map[string]bool{"ops": true, "dev": true, "sales": false} {
		token := idp.IDToken(t, map[string]any{"sub": "1", "groups": []string{groups}})
		if code, _, stderr := urdr(t, "--addr", addr, "-H", "Authorization: Bearer "+token, "status"); (code == 0) != ok {
			t.Errorf("status in the group %s: exit code %d, want success %v: %s", groups, code, ok, stderr)
		}
	}
	if code, _, _ := urdr(t, "--addr", addr, "status"); code == 0 {
		t.Error("status without an ID token succeeded")
	}
}

// Not parallel: it sets the environment.
func TestAdminTakesTheOIDCClientSecretFromTheEnvironment(t *testing.T) {
	idp := oidctest.New(t)
	t.Setenv("URDR_OIDC_CLIENT_SECRET", idp.ClientSecret)
	db := "sqlite:" + sqliteDatabase(t, "urdr.db")
	// Whatever --auth is: the secret may be exported for every run, but not
	// given as a flag.
	startAdmin(t, "--db", db)
	if code, _, stderr := urdr(t, "admin", "--db", db, "--listen", "127.0.0.1:0", "--oidc-client-secret", "another"); code == 0 || !strings.Contains(stderr, "give --auth oidc") {
		t.Errorf("--oidc-client-secret without --auth oidc: exit code %d, stderr %q", code, stderr)
	}
	addr := startAdmin(t, "--db", db, "--auth", "oidc",
		"--oidc-issuer", idp.URL, "--oidc-client-id", idp.ClientID,
		"--oidc-redirect-url", "https://urdr-admin.example.com/oidc/callback", "--oidc-operators", "groups=ops")
	token := idp.IDToken(t, map[string]any{"sub": "1", "groups": []string{"ops"}})
	if code, _, stderr := urdr(t, "--addr", addr, "-H", "Authorization: Bearer "+token, "status"); code != 0 {
		t.Errorf("status: exit code %d: %s", code, stderr)
	}
	// Set but empty, as a deployment leaves a secret it has none of.
	t.Setenv("URDR_OIDC_CLIENT_SECRET", "")
	startAdmin(t, "--db", db)
}

func TestAdminAnswersTheHostsAllowedToo(t *testing.T) {
	t.Parallel()
	addr := startAdmin(t, "--db", "sqlite:"+sqliteDatabase(t, "urdr.db"), "--allow-host", "admin.internal")
	for host, ok := range map[string]bool{"admin.internal": true, "localhost": true, "attacker.example": false} {
		code, _, stderr := urdr(t, "--addr", addr, "-H", "Host: "+host, "status")
		if (code == 0) != ok {
			t.Errorf("Host %s: exit code %d, want success %v: %s", host, code, ok, stderr)
		}
	}
}

func TestAdminAnswersOnlyTheHostsAllowedOnAnAddressOthersReach(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the test listens on every interface and dials 0.0.0.0")
	}
	t.Parallel()
	db := "sqlite:" + sqliteDatabase(t, "urdr.db")
	code, _, stderr := urdr(t, "admin", "--db", db, "--listen", "0.0.0.0:0")
	if code == 0 || !strings.Contains(stderr, "not a loopback address") {
		t.Errorf("without --allow-host: exit code %d, stderr %q", code, stderr)
	}
	code, _, stderr = urdr(t, "admin", "--db", db, "--listen", "0.0.0.0:0", "--allow-host", "admin.internal", "--open")
	if code == 0 || !strings.Contains(stderr, "--open opens the console at a loopback --listen") {
		t.Errorf("with --open: exit code %d, stderr %q", code, stderr)
	}

	addr := startAdmin(t, "--db", db, "--listen", "0.0.0.0:0", "--allow-host", "admin.internal")
	for host, ok := range map[string]bool{"admin.internal": true, "localhost": false, "127.0.0.1": false, "attacker.example": false} {
		code, _, stderr := urdr(t, "--addr", addr, "-H", "Host: "+host, "status")
		if (code == 0) != ok {
			t.Errorf("Host %s: exit code %d, want success %v: %s", host, code, ok, stderr)
		}
	}
}

func TestAdminOpensTheConsoleInABrowser(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the test stands in for xdg-open")
	}
	dir := t.TempDir()
	opened := filepath.Join(dir, "opened")
	if err := os.WriteFile(filepath.Join(dir, "xdg-open"), []byte("#!/bin/sh\necho \"$1\" > "+opened+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	addr := startAdmin(t, "--db", "sqlite:"+sqliteDatabase(t, "urdr.db"), "--open")
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := os.ReadFile(opened)
		if err == nil && strings.TrimSpace(string(got)) == addr+"/" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("opened %q, %v; want %s/", got, err, addr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAdminOpensAPathSQLiteWouldReadAsAURI(t *testing.T) {
	t.Parallel()
	path := sqliteDatabase(t, "a#b?c%20d.db")
	addr := startAdmin(t, "--db", "sqlite:"+path)
	if code, _, stderr := urdr(t, "--addr", addr, "status"); code != 0 {
		t.Fatalf("status: exit code %d: %s", code, stderr)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "a#b?c%20d.db") {
			t.Errorf("file %s was created", e.Name())
		}
	}
}

func TestAdminCreatesNoDatabase(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	code, _, stderr := urdr(t, "admin", "--db", "sqlite:"+filepath.Join(dir, "a%20b#c.db"), "--listen", "127.0.0.1:0")
	if code == 0 {
		t.Errorf("exit code 0, want an error; stderr %q", stderr)
	}
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		t.Errorf("files were created: %v", entries)
	}
}

func TestAdminRefusesADatabaseNotMigrated(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "empty.db")
	if err := sqlitetest.Open(t, path).DB().PingContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := urdr(t, "admin", "--db", "sqlite:"+path, "--listen", "127.0.0.1:0")
	if code == 0 || !strings.Contains(stderr, "not a migrated urdr database") {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
}

func TestAdminRefusesAnotherDatabaseURL(t *testing.T) {
	t.Parallel()
	code, _, stderr := urdr(t, "admin", "--db", "mysql://localhost/app")
	if code == 0 || !strings.Contains(stderr, "want postgres://... or sqlite:<path>") {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
}
