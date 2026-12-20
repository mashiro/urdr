package backend_test

import (
	"context"
	"errors"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestPostgresError(t *testing.T) {
	cfg := backend.Postgres{URL: "postgres://%"}
	app, closeDB, err := cfg.Open(t.Context())
	if err == nil || app != nil || closeDB != nil {
		t.Fatal("expected only an open error")
	}
}

func TestPostgresCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg := backend.Postgres{URL: postgrestest.URL(t)}
	app, closeDB, err := cfg.Open(ctx)
	if !errors.Is(err, context.Canceled) || app != nil || closeDB != nil {
		t.Fatal("expected cancellation", err)
	}
}

func TestPostgresAppPanicClosesPool(t *testing.T) {
	t.Parallel()
	cfg := backend.Postgres{URL: postgrestest.Pool(t).Config().ConnString()}
	var captured *urdr.App
	defer func() {
		if recover() == nil || captured == nil {
			t.Fatal("expected app initialization panic")
		}
		if postgres.Pool(captured.Store()).Ping(t.Context()) == nil {
			t.Fatal("pool still open after panic")
		}
	}()
	_, _, _ = cfg.Open(t.Context(), func(app *urdr.App) { captured = app }, urdr.WithMaxAttempts(0))
}
