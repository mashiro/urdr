package urdr_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/urdrtest"
)

func TestFixedGroupRegistration(t *testing.T) {
	a := urdr.New(urdrtest.NewCluster())
	s := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
	action := urdr.NewAction(a, "notices")
	fn := func(context.Context, urdr.ActionContext, *task.Created) error {
		return urdr.Skip(errors.New("failed"))
	}
	urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", fn)
	event := urdr.Envelope[*task.TaskEvent]{Position: "p", Event: task.Created_builder{Title: "one"}.TaskEvent()}
	if got := urdrtest.React(t, action, s, event); got.Err == nil || got.Skipped != "" {
		t.Fatal("a required action cannot skip")
	}
	view := urdr.NewView(a, "list")
	observe := func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil }
	urdr.Observe(view, s, observe)
	for name, misuse := range map[string]func(){
		"duplicate stream": func() { urdr.Observe(view, s, observe) },
		"duplicate ID":     func() { urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", fn) },
		"empty ID":         func() { urdr.On(action, s, (*task.TaskEvent).GetCreated, "", fn) },
		"invalid case":     func() { urdr.On(action, s, func(*task.TaskEvent) *task.Created { return nil }, "bad", fn) },
		"copy":             func() { urdr.NewView(a, "copy", urdr.WithStart(urdr.FromReactor("list"))) },
		"give up":          func() { urdr.NewAction(a, "optional", urdr.WithGiveUpAfter(time.Minute)) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("registration succeeded")
				}
			}()
			misuse()
		})
	}
}

func TestRunIsolatesIncompatibleGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cell := urdrtest.NewCluster()
	makeApp := func(rev int) *urdr.App {
		a := urdr.New(cell)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
		view := urdr.NewView(a, "changed", urdr.WithHandlerVersion(rev))
		urdr.Observe(view, stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
		return a
	}
	if err := makeApp(1).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	app := makeApp(2)
	if err := app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("revision change returned %v", err)
	}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "other")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	ok := urdr.NewView(app, "unchanged")
	urdr.Observe(ok, stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
	out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "1", Title: "first"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	if err := ok.Await(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
}
