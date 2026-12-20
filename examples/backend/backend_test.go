package backend_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/backend"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestPostgres(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	cfg := backend.Postgres{URL: pool.Config().ConnString()}
	var app *urdr.App
	t.Run("tasks", func(t *testing.T) { app = exercise(t, cfg.Open) })
	if app != nil && app.Check(t.Context()) == nil {
		t.Fatal("pool still open after cleanup")
	}
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresError(t *testing.T) {
	cfg := backend.Postgres{URL: "postgres://%"}
	app, closeDB, err := cfg.Open(t.Context())
	if err == nil || app != nil || closeDB != nil {
		t.Fatal("expected only an open error")
	}
}

func exercise(t *testing.T, open func(context.Context, ...urdr.Option) (*urdr.App, func(), error)) *urdr.App {
	t.Helper()
	ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "alice"), 15*time.Second)
	defer cancel()
	app, closeDB, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeDB)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	r := urdr.NewReactor(app, "titles")
	id := urdr.NewID()
	var seen atomic.Bool
	urdr.Observe(r, stream, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		if d.ID == id && d.Position != "" && d.Event.GetCreated().GetTitle() == "Pack" {
			seen.Store(true)
		}
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	req := task.CreateTaskRequest_builder{TaskId: id, Title: "Pack", CommandId: urdr.NewID()}.Build()
	result, err := create.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if result.Version != 1 || result.Token == "" {
		t.Fatal(result)
	}
	state, version, err := stream.State(ctx, id)
	if err != nil || version != 1 || state.Title != "Pack" {
		t.Fatal(state, version, err)
	}
	if err := r.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	if !seen.Load() {
		t.Fatal("missing task delivery")
	}
	return app
}
