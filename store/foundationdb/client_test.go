//go:build fdb

package foundationdb_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store/foundationdb"
)

type interrupted struct {
	urdr.ClusterClient
	before   func()
	attempts int
}

func (c *interrupted) CommitDecision(ctx context.Context, req *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	c.attempts++
	if c.before != nil {
		c.before()
		c.before = nil
	}
	out, err := c.ClusterClient.CommitDecision(ctx, req)
	if err == nil && c.attempts == 2 {
		return nil, connect.NewError(connect.CodeUnavailable, "lost reply")
	}
	return out, err
}

func TestTasks(t *testing.T) {
	ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "owner"), 10*time.Second)
	defer cancel()
	open := func() urdr.ClusterClient {
		client, err := foundationdb.Open("/tmp/4500.cluster", "tasks", "tasks-a", "task")
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	peer := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.ConnectClient(open()), "task")
	if _, err := foundationdb.Open("/tmp/4500.cluster", "tasks", "tasks-a", "other"); err == nil {
		t.Fatal("rebound stream type")
	}
	id := urdr.NewID()
	create := task.NewTaskServiceCreateTaskCommand(peer, tasks.Task.Create)
	first, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "first", CommandId: urdr.NewID()}.Build())
	if err != nil || first.Version != 1 {
		t.Fatal(first, err)
	}
	probe := &interrupted{ClusterClient: open(), before: func() {
		other := task.NewTaskServiceRenameTaskCommand(peer, tasks.Task.Rename)
		result, e := other.Execute(ctx, task.RenameTaskRequest_builder{TaskId: id, Title: "second", CommandId: urdr.NewID()}.Build())
		if e != nil || result.Version != 2 {
			t.Fatal(result, e)
		}
	}}
	app := urdr.ConnectClient(probe)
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
	cold := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.ConnectClient(open()), "task")
	state, version, err := cold.StateAt(ctx, id, 0)
	if err != nil || version != 3 || state.Title != "third" {
		t.Fatal(state, version, err)
	}
	replay, err := task.NewTaskServiceRenameTaskCommand(cold, tasks.Task.Rename).Execute(ctx, req)
	if err != nil || replay.Token != result.Token {
		t.Fatal(replay, err)
	}
	r := urdr.NewReactor(app, "titles")
	positions := make(chan string, 3)
	urdr.Observe(r, stream, func(ctx context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		select {
		case positions <- d.Position:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx) }()
	defer func() { cancel(); <-done }()
	if err := r.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	if len(positions) != 3 || <-positions != first.Token || <-positions == "" || <-positions != result.Token {
		t.Fatal("delivery positions")
	}
}
