package backend_test

import (
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestPostgres(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	cfg := backend.Postgres{StreamTypes: []string{"task"}, ConnString: pool.Config().ConnString()}
	var app *urdr.App
	t.Run("tasks", func(t *testing.T) { app = exercise(t, cfg) })
	if app != nil && app.Check(t.Context()) == nil {
		t.Fatal("pool still open after Close")
	}
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}
