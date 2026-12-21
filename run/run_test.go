package run

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/urdrtest"
)

func TestConfiguration(t *testing.T) {
	cfg := Config{CORS: true}
	t.Setenv("ADDR", "broken")
	t.Setenv("CORS_ORIGINS", "*,https://example.com")
	t.Setenv("DATABASE_URL", "postgres://user:secret@localhost/db")
	err := Run(t.Context(), cfg)
	for _, want := range []string{"ADDR", "CORS_ORIGINS", "Open", "App"} {
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("want %s without secrets, got %v", want, err)
		}
	}
	t.Setenv("DATABASE_URL", "")
	if err := Run(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("missing URL: %v", err)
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
			p := &probe{Cell: urdrtest.NewCluster(), fail: fail}
			cfg := Config{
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

func TestOpenReceivesDatabaseURLOrDefault(t *testing.T) {
	// A single opener always receives the configured URL, independent of scheme.
	cfg := Config{DefaultURL: "test://default",
		App: func(urdr.Cell, ...urdr.Option) (*urdr.App, Server) { panic("unexpected app") },
	}
	for _, raw := range []string{"", "postgresql://localhost/db", "fdb://tasks?source=id&shards=2", "mysql://localhost/db"} {
		t.Setenv("DATABASE_URL", raw)
		want := raw
		if raw == "" {
			want = cfg.DefaultURL
		}
		cfg.Open = func(_ context.Context, got string) (urdr.Cell, error) {
			if got != want {
				t.Errorf("URL = %q, want %q", got, want)
			}
			return nil, errStartup
		}
		if err := Run(t.Context(), cfg); !errors.Is(err, errStartup) {
			t.Fatal(err)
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

func TestListenerAddress(t *testing.T) {
	cfg := Config{
		DefaultURL: "test://db",
		Open:       func(context.Context, string) (urdr.Cell, error) { return nil, nil },
		App:        func(urdr.Cell, ...urdr.Option) (*urdr.App, Server) { return nil, Server{} },
	}
	for _, tc := range []struct{ fallback, addr, want string }{
		{"", "", ":8080"},
		{"127.0.0.1:8080", "", "127.0.0.1:8080"},
		{"127.0.0.1:8080", ":9091", ":9091"},
	} {
		t.Setenv("ADDR", tc.addr)
		cfg.DefaultAddr = tc.fallback
		env, err := readEnv(cfg)
		if err != nil || env.addr != tc.want {
			t.Errorf("default %q, ADDR %q: got %q, %v, want %q", tc.fallback, tc.addr, env.addr, err, tc.want)
		}
	}
}
