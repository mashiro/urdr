package run_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/urdrtest"
)

func exercise(t *testing.T, open run.OpenCell, raw string) *urdr.App {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cell, err := open(ctx, raw, []string{"task"})
	if err != nil {
		t.Fatal(err)
	}
	app := urdr.New(cell, urdr.WithCloser(cell))
	closeOnCleanup(t, app)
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
