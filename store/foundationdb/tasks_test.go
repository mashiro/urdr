//go:build fdb

package foundationdb_test

import (
	"context"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/urdrtest"
)

type interrupted struct {
	store.Store
	before   func()
	attempts int
}

func (c *interrupted) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Writer, []store.Record) error) ([]store.Record, error) {
	c.attempts++
	if c.attempts == 1 {
		c.before()
	}
	return c.Store.Append(ctx, a, inline)
}

func TestTasks(t *testing.T) {
	ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "owner"), 10*time.Second)
	defer cancel()
	open := func() store.Store {
		client, err := foundationdb.OpenStore("/tmp/4500.cluster", "tasks", "tasks-a", 2)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	peer := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(open()), "task")
	id := urdr.NewID()
	create := task.NewTaskServiceCreateTaskCommand(peer, tasks.Task.Create)
	first, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "first", CommandId: urdr.NewID()}.Build())
	if err != nil || first.Version != 1 {
		t.Fatal(first, err)
	}
	probe := &interrupted{Store: open(), before: func() {
		other := task.NewTaskServiceRenameTaskCommand(peer, tasks.Task.Rename)
		result, e := other.Execute(ctx, task.RenameTaskRequest_builder{TaskId: id, Title: "second", CommandId: urdr.NewID()}.Build())
		if e != nil || result.Version != 2 {
			t.Fatal(result, e)
		}
	}}
	app := urdr.New(probe)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	rename := task.NewTaskServiceRenameTaskCommand(stream, tasks.Task.Rename)
	req := task.RenameTaskRequest_builder{TaskId: id, Title: "third", CommandId: urdr.NewID()}.Build()
	result, err := rename.Execute(ctx, req)
	if err != nil || probe.attempts != 2 || result.Version != 3 || result.Token == "" {
		t.Fatal(result, probe.attempts, err)
	}
	coldApp := urdr.New(open())
	cold := urdr.NewStream[tasks.Task, *task.TaskEvent](coldApp, "task")
	state, version, err := cold.State(ctx, id)
	if err != nil || version != 3 || state.Title != "third" {
		t.Fatal(state, version, err)
	}
	replay, err := task.NewTaskServiceRenameTaskCommand(cold, tasks.Task.Rename).Execute(ctx, req)
	if err != nil || replay.Token != result.Token {
		t.Fatal(replay, err)
	}
	r := urdr.NewReactor(coldApp, "titles")
	positions := make(chan string, 3)
	urdr.Observe(r, cold, func(ctx context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		select {
		case positions <- d.Position:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	renames := urdr.NewReactor(coldApp, "renames")
	renamed := make(chan string, 2)
	urdr.ObserveTo(renames, cold, (*task.TaskEvent).GetRenamed, func(ctx context.Context, _ urdr.Delivery[*task.TaskEvent], ev *task.Renamed) error {
		select {
		case renamed <- ev.GetTitle():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	urdrtest.RunContext(ctx, t, coldApp)
	if err := r.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, coldApp)
	st, err := coldApp.Status(ctx)
	if err != nil || len(st.Reactors) != 2 || st.Reactors[0].Behind != 0 || st.Reactors[1].Behind != 0 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	if len(positions) != 3 || <-positions != first.Token || <-positions == "" || <-positions != result.Token {
		t.Fatal("delivery positions")
	}
	if len(renamed) != 2 || <-renamed != "second" || <-renamed != "third" {
		t.Fatal("ObserveTo renames")
	}
}
