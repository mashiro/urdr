package run

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/urdrtest"
)

type testDriver struct{ open OpenCell }

func (testDriver) Schemes() []string                     { return []string{"test"} }
func (d testDriver) ParseURL(*url.URL) (OpenCell, error) { return d.open, nil }

func TestConfiguration(t *testing.T) {
	cfg := Config{CORS: true, Authenticate: func(map[string]string) func(http.Handler) http.Handler { panic("invalid settings must stop startup") }}
	t.Setenv("ADDR", "broken")
	t.Setenv("CORS_ORIGINS", "*,https://example.com")
	t.Setenv("DATABASE_URL", "postgres://user:secret@localhost/db")
	t.Setenv("USERS", "a:secret,b:secret")
	err := Run(t.Context(), cfg)
	for _, want := range []string{"ADDR", "USERS", "CORS_ORIGINS", "DATABASE_URL", "postgres.Driver", "App", "StreamTypes"} {
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("want %s without secrets, got %v", want, err)
		}
	}
	for _, bad := range []string{"", "alice", "a:", ":b", "a:a,a:b", "a:a,b:a"} {
		if _, err := parseUsers(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	users, err := parseUsers("alice:a, bob:b")
	if err != nil || users["alice"] != "a" || users["bob"] != "b" {
		t.Fatal(users, err)
	}
	for _, bad := range []string{"null", "https://example.com/path", "*,https://example.com", "http://localhost:80"} {
		if _, err := corsOrigins(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, err := corsOrigins("https://example.com, http://localhost:5173"); err != nil {
		t.Fatal(err)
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
	t.Setenv("DATABASE_URL", "test://db")
	for _, fail := range []string{"open", "migrate", "check", "restore", "serve"} {
		t.Run(fail, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := &probe{Cell: urdrtest.NewCluster("task"), fail: fail}
			cfg := Config{
				Drivers: []Driver{testDriver{func(_ context.Context, types []string) (urdr.Cell, error) {
					if !slices.Equal(types, []string{"task"}) {
						t.Fatal(types)
					}
					if err := p.step("open"); err != nil {
						return nil, err
					}
					return p, nil
				}}},
				StreamTypes: []string{"task"},
				Telemetry: func(context.Context) (urdr.Option, func(context.Context) error, error) {
					_ = p.step("start")
					return urdr.WithCloser(appCloser{p}), func(flush context.Context) error {
						if _, ok := flush.Deadline(); !ok || flush.Err() != nil {
							t.Error("invalid flush context")
						}
						return p.step("flush")
					}, nil
				},
				App: func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, Server) {
					_ = p.step("build")
					return urdr.New(cell, opts...), Server{AfterMigrate: func(context.Context) error {
						if fail == "restore" {
							cancel()
						}
						return p.step("restore")
					}}
				},
			}
			t.Setenv("ADDR", "127.0.0.1:99999")
			err := Run(ctx, cfg)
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

func TestDriverSelection(t *testing.T) {
	for _, tc := range []struct{ url, want string }{
		{"fdb://tasks?source=id&shards=2", "foundationdb.Driver"},
		{"postgresql://localhost/db", "postgres.Driver"},
		{"mysql://localhost/db", "mysql"},
		{"postgres:localhost", "URL"},
		{"test://db", "multiple"},
	} {
		_, err := selectDriver(tc.url, []Driver{testDriver{}, testDriver{}})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.url, err)
		}
	}
}

func TestIfOTLP(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	called := false
	start := IfOTLP(func(context.Context) (urdr.Option, func(context.Context) error, error) {
		called = true
		return nil, nil, nil
	})
	if _, _, err := start(t.Context()); err != nil || called {
		t.Fatalf("unexpected startup: %v", err)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
	if _, _, err := start(t.Context()); err != nil || !called {
		t.Fatalf("telemetry did not start: %v", err)
	}
}
