package run_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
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
	cell, err := postgres.Open(t.Context(), "postgres://%", []string{"task"})
	if err == nil || cell != nil {
		t.Fatal("expected only an open error")
	}
}

func TestPostgresCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cell, err := postgres.Open(ctx, postgrestest.URL(t), []string{"task"})
	if !errors.Is(err, context.Canceled) || cell != nil {
		t.Fatal("expected cancellation", err)
	}
}

func TestPostgresAppPanicClosesPool(t *testing.T) {
	t.Setenv("DATABASE_URL", postgrestest.Pool(t).Config().ConnString())
	var captured *urdr.App
	defer func() {
		if recover() == nil || captured == nil {
			t.Fatal("expected app initialization panic")
		}
		if captured.Check(t.Context()) == nil {
			t.Fatal("pool still open after panic")
		}
	}()
	_ = run.Run(t.Context(), run.Config{
		Open: postgres.Open, StreamTypes: []string{"task"},
		App: func(c urdr.Cell, _ ...urdr.Option) (*urdr.App, run.Server) {
			return urdr.New(c, func(app *urdr.App) { captured = app }, urdr.WithMaxAttempts(0)), run.Server{}
		},
	})
}

// WithCloser transfers the pool to the App. Close closes it once.
func TestPostgresCloseClosesPool(t *testing.T) {
	t.Parallel()
	db := postgrestest.Pool(t)
	cell, err := postgres.Open(t.Context(), db.Config().ConnString(), []string{"task"})
	if err != nil {
		t.Fatal(err)
	}
	app := urdr.New(cell, urdr.WithCloser(cell))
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
	cell, err := postgres.Open(t.Context(), db.Config().ConnString(), []string{"task"})
	if err != nil {
		t.Fatal(err)
	}
	app := urdr.New(cell, urdr.WithCloser(cell))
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
