package urdr

import (
	"os"
	"strings"
	"testing"
)

func TestParseEnv(t *testing.T) {
	got, err := parseEnv("\ufeff# comment\r\n\n" +
		"DATABASE_URL=postgres://u:p#x$y@host/db?sslmode=disable&pool_max_conns=20\r\n" +
		"  export NAME = a b  # trailing\n" +
		"SINGLE='a # b' # trailing\n" +
		`DOUBLE="C:\n$HOME"` + "\n" +
		"EMPTY=\nCOMMENTED= # nothing\nLAST=1\nLAST=2")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"DATABASE_URL": "postgres://u:p#x$y@host/db?sslmode=disable&pool_max_conns=20",
		"NAME":         "a b", "SINGLE": "a # b", "DOUBLE": `C:\n$HOME`,
		"EMPTY": "", "COMMENTED": "", "LAST": "2",
	}
	if len(got) != len(want) {
		t.Errorf("got %q", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
}

func TestParseEnvNamesTheLineAndNotItsText(t *testing.T) {
	for _, bad := range []string{"secret", "=secret", "MY KEY=secret", "1KEY=secret", "KEY='secret", `KEY="secret`, `KEY="a"secret`, "KEY=secret\x00"} {
		_, err := parseEnv("OK=1\n" + bad + "\n")
		if err == nil || !strings.Contains(err.Error(), "line 2") || strings.Contains(err.Error(), "secret") {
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
	if err := loadDotEnv(); err == nil || !strings.HasPrefix(err.Error(), ".env: line 1") {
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
