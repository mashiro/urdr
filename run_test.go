package urdr_test

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/urdrtest"
)

// cleanEnv keeps the developer's own settings from Run: it moves the test to
// a directory without .env files and empties the optional variables. Call it
// before setting any.
func cleanEnv(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	for _, key := range []string{"APP_ENV", "ADDR", "ADMIN_ADDR", "CORS_ORIGINS"} {
		t.Setenv(key, "")
	}
}

func TestRunReportsConfigurationErrorsTogether(t *testing.T) {
	cleanEnv(t)
	t.Setenv("ADDR", "broken")
	t.Setenv("ADMIN_ADDR", "127.0.0.1:99999")
	t.Setenv("CORS_ORIGINS", "*,https://example.com")
	t.Setenv("DATABASE_URL", "postgres://user:secret@localhost/db")
	err := urdr.RunContext(t.Context(), urdr.Config{})
	for _, want := range []string{"ADDR: address broken", "ADMIN_ADDR:", "CORS_ORIGINS", "Open", "App"} {
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("want %s without secrets, got %v", want, err)
		}
	}
	t.Setenv("DATABASE_URL", "")
	if err := urdr.RunContext(t.Context(), urdr.Config{}); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("missing URL: %v", err)
	}
}

type probe struct {
	urdr.Cell
	calls []string
	fail  string
}

var errStartup = errors.New("startup failure")
var errClose = errors.New("close failure")

func (p *probe) step(name string) error {
	p.calls = append(p.calls, name)
	if name == p.fail {
		return errStartup
	}
	return nil
}
func (p *probe) Migrate(context.Context) error { return p.step("migrate") }
func (p *probe) Check(context.Context) error   { return p.step("check") }
func (p *probe) Close() error                  { _ = p.step("cell close"); return errClose }

type appCloser struct{ p *probe }

func (c appCloser) Close() error { return c.p.step("app close") }

func TestStartupFailures(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	for _, fail := range []string{"open", "migrate", "check", "restore", "serve"} {
		t.Run(fail, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := &probe{Cell: urdrtest.NewCluster(), fail: fail}
			cfg := urdr.Config{
				Open: func(_ context.Context, raw string) (urdr.Cell, error) {
					if raw != "test://db" {
						t.Fatal(raw)
					}
					if err := p.step("open"); err != nil {
						return nil, err
					}
					return p, nil
				},
				Telemetry: func(context.Context) (urdr.Option, func(context.Context) error, error) {
					_ = p.step("start")
					return urdr.WithCloser(appCloser{p}), func(flush context.Context) error {
						if _, ok := flush.Deadline(); !ok || flush.Err() != nil {
							t.Error("invalid flush context")
						}
						return p.step("flush")
					}, nil
				},
				App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
					_ = p.step("build")
					return urdr.New(cell, opts...), urdr.Server{AfterMigrate: func(context.Context) error {
						if fail == "restore" {
							cancel()
						}
						return p.step("restore")
					}}
				},
			}
			taken, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = taken.Close() }()
			t.Setenv("ADDR", taken.Addr().String())
			err = urdr.RunContext(ctx, cfg)
			steps := []string{"start", "open", "build", "migrate", "check", "restore", "serve"}
			want := steps[:slices.Index(steps, fail)+1]
			if fail == "serve" {
				want = want[:len(want)-1]
			} else if !errors.Is(err, errStartup) {
				t.Fatal(err)
			}
			if fail != "open" {
				want = append(want, "app close", "cell close")
				if !errors.Is(err, errClose) {
					t.Error(err)
				}
			}
			want = append(want, "flush")
			if !slices.Equal(p.calls, want) {
				t.Errorf("got %v, want %v", p.calls, want)
			}
		})
	}
}

func TestRunRefusesEveryOriginBesideTheAppsOwn(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	t.Setenv("CORS_ORIGINS", "*")
	p := &probe{Cell: urdrtest.NewCluster()}
	err := urdr.RunContext(t.Context(), urdr.Config{
		Open: func(context.Context, string) (urdr.Cell, error) { return p, nil },
		App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(cell, opts...), urdr.Server{Services: []urdr.ServeOption{urdr.CORS("https://shop.example")}}
		},
	})
	if err == nil || !strings.Contains(err.Error(), "CORS_ORIGINS") || slices.Contains(p.calls, "migrate") {
		t.Fatal(p.calls, err)
	}
}

func TestRunAllowsEveryOriginTwice(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	t.Setenv("CORS_ORIGINS", "*")
	p := &probe{Cell: urdrtest.NewCluster(), fail: "migrate"}
	err := urdr.RunContext(t.Context(), urdr.Config{
		Open: func(context.Context, string) (urdr.Cell, error) { return p, nil },
		App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(cell, opts...), urdr.Server{Services: []urdr.ServeOption{urdr.CORS("*")}}
		},
	})
	if !errors.Is(err, errStartup) {
		t.Fatalf("did not reach migration: %v", err)
	}
}

func TestRunPanicsOnTheAppsOriginsBeforeMigrating(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	t.Setenv("CORS_ORIGINS", "https://b.example")
	p := &probe{Cell: urdrtest.NewCluster()}
	defer func() {
		if r := recover(); r == nil || slices.Contains(p.calls, "migrate") {
			t.Fatal(p.calls, r)
		}
	}()
	_ = urdr.RunContext(t.Context(), urdr.Config{
		Open: func(context.Context, string) (urdr.Cell, error) { return p, nil },
		App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(cell, opts...), urdr.Server{Services: []urdr.ServeOption{urdr.CORS("*", "https://a.example")}}
		},
	})
}

func TestRunPanicsOnASecondAdminServerBeforeMigrating(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	p := &probe{Cell: urdrtest.NewCluster()}
	defer func() {
		if r := recover(); r == nil || slices.Contains(p.calls, "migrate") {
			t.Fatal(p.calls, r)
		}
	}()
	_ = urdr.RunContext(t.Context(), urdr.Config{
		Open: func(context.Context, string) (urdr.Cell, error) { return p, nil },
		App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
			return urdr.New(cell, opts...), urdr.Server{
				Services: []urdr.ServeOption{urdr.AdminServer("127.0.0.1:0")},
				Admin:    []urdr.AdminOption{urdr.ServeReflection()},
			}
		},
	})
}

func TestRunRefusesANilApp(t *testing.T) {
	cleanEnv(t)
	t.Setenv("DATABASE_URL", "test://db")
	err := urdr.RunContext(t.Context(), urdr.Config{
		Open: func(context.Context, string) (urdr.Cell, error) { return urdrtest.NewCluster(), nil },
		App:  func(urdr.Cell, ...urdr.Option) (*urdr.App, urdr.Server) { return nil, urdr.Server{} },
	})
	if err == nil || !strings.Contains(err.Error(), "nil App") {
		t.Fatal(err)
	}
}

func TestRunPassesDatabaseURLToOpen(t *testing.T) {
	cleanEnv(t)
	// The opener receives the configured URL whatever its scheme.
	for _, want := range []string{"postgresql://localhost/db", "fdb://tasks?source=id&shards=2", "mysql://localhost/db"} {
		t.Setenv("DATABASE_URL", want)
		err := urdr.RunContext(t.Context(), urdr.Config{
			App: func(urdr.Cell, ...urdr.Option) (*urdr.App, urdr.Server) { panic("unexpected app") },
			Open: func(_ context.Context, got string) (urdr.Cell, error) {
				if got != want {
					t.Errorf("URL = %q, want %q", got, want)
				}
				return nil, errStartup
			},
		})
		if !errors.Is(err, errStartup) {
			t.Fatal(err)
		}
	}
}

// unsetenv unsets key until the test ends.
func unsetenv(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
}

func TestRunReadsDotEnvBeforeTelemetryAndOpen(t *testing.T) {
	cleanEnv(t)
	if err := os.WriteFile(".env", []byte("DATABASE_URL=test://file\nADDR=127.0.0.1:0\nURDR_TEST_DOTENV=file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	unsetenv(t, "DATABASE_URL")
	unsetenv(t, "URDR_TEST_DOTENV")
	t.Setenv("ADDR", "127.0.0.1:1")
	started := false
	err := urdr.RunContext(t.Context(), urdr.Config{
		Telemetry: func(context.Context) (urdr.Option, func(context.Context) error, error) {
			started = true
			if got := os.Getenv("URDR_TEST_DOTENV"); got != "file" {
				t.Errorf("telemetry sees %q, want the value in .env", got)
			}
			return nil, nil, nil
		},
		Open: func(_ context.Context, raw string) (urdr.Cell, error) {
			if raw != "test://file" {
				t.Errorf("URL = %q, want the one in .env", raw)
			}
			return nil, errStartup
		},
		App: func(urdr.Cell, ...urdr.Option) (*urdr.App, urdr.Server) { panic("unexpected app") },
	})
	if !errors.Is(err, errStartup) || !started {
		t.Fatal(started, err)
	}
	if got := os.Getenv("ADDR"); got != "127.0.0.1:1" {
		t.Errorf("ADDR = %q; .env replaced the environment's", got)
	}
}
