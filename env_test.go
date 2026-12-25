package urdr

import (
	"os"
	"slices"
	"strings"
	"testing"
)

func TestLoadDotEnvReadsAURLAsWritten(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("APP_ENV", "")
	const url = "postgres://u:p#x@host/db?sslmode=disable&pool_max_conns=20"
	t.Setenv("URDR_TEST_URL", "")
	t.Setenv("URDR_TEST_QUOTED", "")
	for _, key := range []string{"URDR_TEST_URL", "URDR_TEST_QUOTED"} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(".env", []byte("\ufeff# comment\nURDR_TEST_URL="+url+" # trailing\nURDR_TEST_QUOTED='pa$WORD'\n"), 0o600); err != nil {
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
	t.Setenv("APP_ENV", "")
	for _, bad := range []string{"secret", `URDR_TEST_BAD="secret`, "URDR_TEST_BAD='x' secret", "URDR_TEST BAD=secret"} {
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
	t.Setenv("APP_ENV", "")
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

func TestLoadDotEnvPrecedence(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("APP_ENV", "")
	files := []string{".env", ".env.local", ".env.development", ".env.development.local", ".env.staging", ".env.staging.local", ".env.test", ".env.test.local"}
	for _, name := range files {
		// Each file sets FILE, and a variable of its own.
		own := "URDR_TEST" + strings.ToUpper(strings.ReplaceAll(name, ".", "_"))
		if err := os.WriteFile(name, []byte("URDR_TEST_FILE="+name+"\n"+own+"=1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		env  string
		want []string // the files read, first the one that wins
	}{
		{"", []string{".env.development.local", ".env.local", ".env.development", ".env"}},
		{"staging", []string{".env.staging.local", ".env.local", ".env.staging", ".env"}},
		{"test", []string{".env.test.local", ".env.test", ".env"}},
		{"production", []string{".env.local", ".env"}}, // it has no files
	} {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv("APP_ENV", tc.env)
			keys := []string{"URDR_TEST_FILE"}
			for _, name := range files {
				keys = append(keys, "URDR_TEST"+strings.ToUpper(strings.ReplaceAll(name, ".", "_")))
			}
			for _, key := range keys {
				t.Setenv(key, "")
				if err := os.Unsetenv(key); err != nil {
					t.Fatal(err)
				}
			}
			if err := loadDotEnv(); err != nil {
				t.Fatal(err)
			}
			if got := os.Getenv("URDR_TEST_FILE"); got != tc.want[0] {
				t.Errorf("%s wins, want %s", got, tc.want[0])
			}
			for i, name := range files {
				if _, read := os.LookupEnv(keys[i+1]); read != slices.Contains(tc.want, name) {
					t.Errorf("read %s = %v", name, read)
				}
			}
		})
	}
	t.Setenv("APP_ENV", "")
	if err := os.WriteFile(".env.local", []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadDotEnv(); err == nil || !strings.HasPrefix(err.Error(), ".env.local: malformed") {
		t.Errorf("the error does not name the file: %v", err)
	}
	if got, ok := os.LookupEnv("URDR_TEST_FILE"); ok {
		t.Errorf("a malformed file left URDR_TEST_FILE=%q from another", got)
	}
}

func TestReadEnvListensOnADDR(t *testing.T) {
	for addr, want := range map[string]string{"": "127.0.0.1:8080", "127.0.0.1:9091": "127.0.0.1:9091"} {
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

func TestCheckAddr(t *testing.T) {
	for _, bad := range []string{"", "9090", ":", "127.0.0.1:", ":99999", ":nope"} {
		if checkAddr(bad) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	for _, good := range []string{":8080", "127.0.0.1:0", "[::1]:http"} {
		if err := checkAddr(good); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}
