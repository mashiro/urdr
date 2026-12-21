package backend_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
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
	app, err := backend.Postgres{StreamTypes: []string{"task"}, ConnString: "postgres://%"}.Open(t.Context())
	if err == nil || app != nil {
		t.Fatal("expected only an open error")
	}
}

func TestPostgresCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	app, err := backend.Postgres{StreamTypes: []string{"task"}, ConnString: postgrestest.URL(t)}.Open(ctx)
	if !errors.Is(err, context.Canceled) || app != nil {
		t.Fatal("expected cancellation", err)
	}
}

func TestPostgresAppPanicClosesPool(t *testing.T) {
	t.Parallel()
	cfg := backend.Postgres{StreamTypes: []string{"task"}, ConnString: postgrestest.Pool(t).Config().ConnString()}
	var captured *urdr.App
	defer func() {
		if recover() == nil || captured == nil {
			t.Fatal("expected app initialization panic")
		}
		if captured.Check(t.Context()) == nil {
			t.Fatal("pool still open after panic")
		}
	}()
	_, _ = cfg.Open(t.Context(), func(app *urdr.App) { captured = app }, urdr.WithMaxAttempts(0))
}

// The App owns the pool its opener opened: Close closes it, once.
func TestPostgresCloseClosesPool(t *testing.T) {
	t.Parallel()
	db := postgrestest.Pool(t)
	app, err := backend.Postgres{StreamTypes: []string{"task"}, ConnString: db.Config().ConnString()}.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if app.Check(t.Context()) == nil {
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
	db := postgrestest.Pool(t)
	app, err := backend.Postgres{StreamTypes: []string{"task"}, ConnString: db.Config().ConnString()}.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE urdr_meta IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	checked := make(chan error, 1)
	go func() { checked <- app.Check(ctx) }()
	// Wait until Check holds a connection and is blocked by this transaction.
	for {
		var blocked bool
		if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_locks WHERE relation = 'urdr_meta'::regclass AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND NOT granted)").Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- app.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned with a connection in use: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-checked; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the connection was released")
	}
}
