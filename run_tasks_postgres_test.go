package urdr_test

import (
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestPostgres(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	var app *urdr.App
	t.Run("tasks", func(t *testing.T) { app = exercise(t, postgres.Open, pool.Config().ConnString()) })
	if app != nil && app.Check(t.Context()) == nil {
		t.Fatal("pool still open after Close")
	}
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}
