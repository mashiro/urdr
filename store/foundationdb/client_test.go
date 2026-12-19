//go:build fdb

package foundationdb_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/urdrtest"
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
		client, err := foundationdb.Open("/tmp/4500.cluster", "tasks", "tasks-a", 2, "task")
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	peer := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.ConnectClient(open()), "task")
	if _, err := foundationdb.Open("/tmp/4500.cluster", "tasks", "tasks-a", 2, "other"); err == nil {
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
	coldApp := urdr.ConnectClient(open())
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
	if err := foundationdb.Audit(ctx, probe.ClusterClient); err != nil {
		t.Fatalf("foundationdb.Audit = %v", err)
	}
	if len(positions) != 3 || <-positions != first.Token || <-positions == "" || <-positions != result.Token {
		t.Fatal("delivery positions")
	}
	if len(renamed) != 2 || <-renamed != "second" || <-renamed != "third" {
		t.Fatal("ObserveTo renames")
	}
}

func TestDomain(t *testing.T) {
	const file = "/tmp/4500.cluster"
	for _, n := range []int{1, 2, 3, 256} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			domain := "typed" + strconv.Itoa(n)
			open := func(types ...string) *urdr.App {
				c, e := foundationdb.Open(file, domain, domain, n, types...)
				if e != nil {
					t.Fatal(e)
				}
				return urdr.ConnectClient(c)
			}
			app := open("task", "cart")
			if _, e := foundationdb.Open(file, domain, domain, 257-n, "task", "cart"); e == nil {
				t.Fatal("changed shards")
			}
			if _, e := foundationdb.Open(file, domain, domain, n, "task"); e == nil {
				t.Fatal("changed types")
			}
			ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "owner"), 20*time.Second)
			defer cancel()
			id, key := urdr.NewID(), urdr.NewID()
			a := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			b := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			create := task.NewTaskServiceCreateTaskCommand(a, tasks.Task.Create)
			add := load.NewLoadServiceAddItemCommand(b, loadcart.State.Add)
			req := task.CreateTaskRequest_builder{TaskId: id, CommandId: key, Title: "pack"}.Build()
			item := load.AddItemRequest_builder{CartId: id, CommandId: key, Sku: "tea", Quantity: 2}.Build()
			x, e := create.Execute(ctx, req)
			if e != nil || x.Version != 1 {
				t.Fatal(x, e)
			}
			y, e := add.Execute(ctx, item)
			if e != nil || y.Version != 1 || x.Token == y.Token {
				t.Fatal(y, e)
			}
			cold := open("cart", "task")
			if e := cold.Check(ctx); e != nil {
				t.Fatal(e)
			}
			ta := urdr.NewStream[tasks.Task, *task.TaskEvent](cold, "task")
			ca := urdr.NewStream[loadcart.State, *load.CartEvent](cold, "cart")
			xx, e := task.NewTaskServiceCreateTaskCommand(ta, tasks.Task.Create).Execute(ctx, req)
			if e != nil || xx.Token != x.Token || xx.State.Title != "pack" {
				t.Fatal(xx, e)
			}
			yy, e := load.NewLoadServiceAddItemCommand(ca, loadcart.State.Add).Execute(ctx, item)
			if e != nil || yy.Token != y.Token || yy.State.Lines["tea"] != 2 {
				t.Fatal(yy, e)
			}
			r := urdr.NewReactor(cold, "both")
			tasksSeen, cartsSeen := make(chan string, 2), make(chan string, 2)
			urdr.Observe(r, ta, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error { tasksSeen <- d.Position; return nil })
			urdr.Observe(r, ca, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error { cartsSeen <- d.Position; return nil })
			done := make(chan struct{})
			go func() { defer close(done); cold.Run(ctx) }()
			defer func() { cancel(); <-done }()
			for _, token := range []string{x.Token, y.Token} {
				if e := r.Await(ctx, token); e != nil {
					t.Fatal(e)
				}
			}
			if len(tasksSeen) != 1 || len(cartsSeen) != 1 || <-tasksSeen != x.Token || <-cartsSeen != y.Token {
				t.Fatal("wrong deliveries")
			}
		})
	}
}
