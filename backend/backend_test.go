package backend_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

var (
	_ backend.Opener = backend.Postgres{}
	_ backend.Opener = backend.FoundationDB{}
)

// closeOnCleanup closes app when the test ends.
func closeOnCleanup(t *testing.T, app *urdr.App) {
	t.Helper()
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
}

func TestPostgresError(t *testing.T) {
	app, err := backend.Postgres{ConnString: "postgres://%"}.Open(t.Context())
	if err == nil || app != nil {
		t.Fatal("expected only an open error")
	}
}

func TestPostgresCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	app, err := backend.Postgres{ConnString: postgrestest.URL(t)}.Open(ctx)
	if !errors.Is(err, context.Canceled) || app != nil {
		t.Fatal("expected cancellation", err)
	}
}

func TestPostgresAppPanicClosesPool(t *testing.T) {
	t.Parallel()
	cfg := backend.Postgres{ConnString: postgrestest.URL(t)}
	var captured *urdr.App
	defer func() {
		if recover() == nil || captured == nil {
			t.Fatal("expected app initialization panic")
		}
		if postgres.Pool(captured.Store()).Ping(t.Context()) == nil {
			t.Fatal("pool still open after panic")
		}
	}()
	_, _ = cfg.Open(t.Context(), func(app *urdr.App) { captured = app }, urdr.WithMaxAttempts(0))
}

// The App owns the pool its opener opened: Close closes it, once.
func TestPostgresCloseClosesPool(t *testing.T) {
	t.Parallel()
	app, err := backend.Postgres{ConnString: postgrestest.URL(t)}.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pool := postgres.Pool(app.Store())
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if pool.Ping(t.Context()) == nil {
		t.Fatal("pool still open after Close")
	}
	if err := app.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}

// Close returns only once the connections in use have been returned to the
// pool, as pgxpool.Pool.Close does.
func TestPostgresCloseWaitsForConnections(t *testing.T) {
	t.Parallel()
	app, err := backend.Postgres{ConnString: postgrestest.URL(t)}.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := postgres.Pool(app.Store()).Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- app.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned with a connection in use: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	conn.Release()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the connection was released")
	}
}
