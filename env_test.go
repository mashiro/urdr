package urdr

import (
	"os"
	"strings"
	"testing"
)

func TestLoadDotEnvReadsAURLAsWritten(t *testing.T) {
	t.Chdir(t.TempDir())
	const url = "postgres://u:p#x@host/db?sslmode=disable&pool_max_conns=20"
	t.Setenv("URDR_TEST_URL", "")
	t.Setenv("URDR_TEST_QUOTED", "")
	for _, key := range []string{"URDR_TEST_URL", "URDR_TEST_QUOTED"} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(".env", []byte("# comment\nURDR_TEST_URL="+url+" # trailing\nURDR_TEST_QUOTED='pa$WORD'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadDotEnv(); err != nil {
		t.Fatal(err)
	}
	if got := os.Getenv("URDR_TEST_URL"); got != url {
		t.Errorf("URL = %q", got)
	}
	if got := os.Getenv("URDR_TEST_QUOTED"); got != "pa$WORD" {
		t.Errorf("single-quoted = %q", got)
	}
}

func TestLoadDotEnvDoesNotShowTheText(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, bad := range []string{"secret", `URDR_TEST_BAD="secret`, "URDR_TEST_BAD='x' secret"} {
		if err := os.WriteFile(".env", []byte("\n"+bad+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := loadDotEnv(); err == nil || !strings.HasPrefix(err.Error(), ".env: malformed") || strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestLoadDotEnv(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := loadDotEnv(); err != nil {
		t.Fatalf("without a file: %v", err)
	}
	t.Setenv("URDR_TEST_EMPTY", "")
	t.Setenv("URDR_TEST_UNSET", "")
	if err := os.Unsetenv("URDR_TEST_UNSET"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".env", []byte("URDR_TEST_EMPTY=file\nURDR_TEST_UNSET=file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadDotEnv(); err != nil {
		t.Fatal(err)
	}
	if v, ok := os.LookupEnv("URDR_TEST_EMPTY"); v != "" || !ok {
		t.Errorf("a variable set to nothing became %q", v)
	}
	if v := os.Getenv("URDR_TEST_UNSET"); v != "file" {
		t.Errorf("an unset variable is %q, want the file's", v)
	}
	if err := os.WriteFile(".env", []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadDotEnv(); err == nil || !strings.HasPrefix(err.Error(), ".env: malformed") {
		t.Errorf("a malformed file: %v", err)
	}
	if err := os.Remove(".env"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(".env", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := loadDotEnv(); err == nil {
		t.Error("an unreadable .env was ignored")
	}
}

func TestReadEnvListensOnADDR(t *testing.T) {
	for addr, want := range map[string]string{"": ":8080", "127.0.0.1:9091": "127.0.0.1:9091"} {
		t.Setenv("ADDR", addr)
		env, _ := readEnv(Config{})
		if env.addr != want {
			t.Errorf("ADDR %q: got %q, want %q", addr, env.addr, want)
		}
	}
}

func TestCORSOrigins(t *testing.T) {
	for _, bad := range []string{"null", "https://example.com/path", "*,https://example.com", "http://localhost:80"} {
		if _, err := corsOrigins(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, err := corsOrigins("https://example.com, http://localhost:5173"); err != nil {
		t.Fatal(err)
	}
}
