package urdr_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/internal/testutil/restoretest"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestResendAfterARestoreOfPostgres(t *testing.T) {
	pool := postgrestest.Pool(t)
	restoretest.Check(t, openPostgres(t, pool), func() urdr.Cell {
		if _, err := pool.Exec(t.Context(), "UPDATE urdr_meta SET value = gen_random_uuid()::text WHERE key = 'epoch'"); err != nil {
			t.Fatal(err)
		}
		return openPostgres(t, pool)
	})
}

// The App learns the new epoch while it runs.
func TestResendAfterANewEpochInMemory(t *testing.T) {
	cell := urdrtest.NewCluster()
	restoretest.Check(t, cell, func() urdr.Cell {
		cell.StartEpoch()
		return cell
	})
}

// The database is restored while a command decides. Its commit is refused, and
// it must not decide again for a request that names the old epoch.
func TestANewEpochEndsARunningCommand(t *testing.T) {
	ctx := t.Context()
	cell := urdrtest.NewCluster()
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(cell), "task")
	calls := 0
	create := task.NewTaskServiceCreateTaskCommand(stream, func(s tasks.Task, ctx context.Context, r *task.CreateTaskRequest) ([]*task.TaskEvent, error) {
		if calls++; calls%2 == 1 {
			cell.StartEpoch()
		}
		return s.Create(ctx, r)
	})
	saved, err := create.Prepare(ctx, task.CreateTaskRequest_builder{TaskId: "prepared", Title: "x"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.Execute(ctx, saved); urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
		t.Errorf("a prepared request: %v, want %s", err, urdr.ReasonOutcomeUnknown)
	}
	calls = 0
	plain := task.CreateTaskRequest_builder{TaskId: "plain", Title: "x", CommandId: "k"}.Build()
	if _, err := create.Execute(ctx, plain); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a request without a resend: %v, want Unavailable", err)
	}
	if res, err := create.Execute(ctx, plain); err != nil || res.Version != 1 {
		t.Errorf("the same request again: %+v, %v", res, err)
	}
	if _, version, err := stream.State(ctx, "prepared"); err != nil || version != 0 {
		t.Errorf("the prepared request was committed at version %d, %v", version, err)
	}
}

// A destination that forgets command IDs could run a request twice.
func TestARemoteCommandNeedsLastingOutcomes(t *testing.T) {
	ctx := t.Context()
	forgetful := urdr.New(urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{OutcomeRetention: time.Hour}))
	target := urdr.NewStream[tasks.Task, *task.TaskEvent](forgetful, "task")
	createThere := task.NewTaskServiceCreateTaskCommand(target, tasks.Task.Create, urdr.WithAuthorization(urdr.AllowEveryone[*task.CreateTaskRequest]))
	commands := urdr.NewCommandService(task.ServeTaskServiceCreateTask(createThere, task.RespondTaskServiceCreateTask(createThere)))
	for _, c := range []struct {
		least  time.Duration
		accept bool
	}{{0, false}, {2 * time.Hour, false}, {time.Hour, true}} {
		var opts []urdr.RemoteOption
		if c.least > 0 {
			opts = append(opts, urdr.WithRemoteRetention(c.least))
		}
		remote := task.NewTaskServiceCreateTaskRemote(commands, opts...)
		app := urdr.New(urdrtest.NewCluster())
		source := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		create := task.NewTaskServiceCreateTaskCommand(source, tasks.Task.Create)
		sent := make(chan error, 1)
		urdr.React(urdr.NewReactor(app, "sender"), source, func(ctx context.Context, r urdr.Reaction[*task.TaskEvent]) error {
			_, _, err := remote.Send(ctx, r, "copy", task.CreateTaskRequest_builder{TaskId: r.ID, Title: "x"}.Build())
			sent <- err
			return nil
		})
		urdrtest.Run(t, app)
		if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: c.least.String(), Title: "x"}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := <-sent; (err == nil) != c.accept || !c.accept && connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("WithRemoteRetention(%v): %v, want accepted = %v", c.least, err, c.accept)
		}
	}
}
