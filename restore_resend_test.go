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
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestResendAfterARestoreOfPostgres(t *testing.T) {
	pool := postgrestest.Pool(t)
	restoretest.Check(t, openPostgres(t, pool), func() urdr.Cell {
		db, err := postgres.NewRecovery(t.Context(), pool, recovery.EpochDirectory(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		restoretest.Restart(t, db)
		return openPostgres(t, pool)
	})
}

func TestResendAfterANewEpochInMemory(t *testing.T) {
	cell := urdrtest.NewCluster()
	restoretest.Check(t, cell, func() urdr.Cell {
		restoretest.Restart(t, cell.Recovery(recovery.EpochDirectory(t.TempDir())))
		c, err := cell.Reopen()
		if err != nil {
			t.Fatal(err)
		}
		return c
	})
}

// The database is restored while a command decides. Its commit is refused, and
// it must not decide again for a request that names the old epoch.
func TestANewEpochEndsARunningCommand(t *testing.T) {
	ctx := t.Context()
	for _, prepared := range []bool{true, false} {
		cell := urdrtest.NewCluster()
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(cell), "task")
		calls := 0
		create := task.NewTaskServiceCreateTaskCommand(stream, func(s tasks.Task, ctx context.Context, r *task.CreateTaskRequest) ([]*task.TaskEvent, error) {
			calls++
			restoretest.Restart(t, cell.Recovery(recovery.EpochDirectory(t.TempDir())))
			return s.Create(ctx, r)
		})
		req := task.CreateTaskRequest_builder{TaskId: "id", Title: "x", CommandId: "k"}.Build()
		if prepared {
			var err error
			req, err = create.Prepare(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := create.Execute(ctx, req); !urdr.BeforeRestore(err) || connect.CodeOf(err) != connect.CodeAborted || calls != 1 {
			t.Errorf("prepared=%v: %v, calls %d, want a restore after one attempt", prepared, err, calls)
		}
		fresh, err := cell.Reopen()
		if err != nil {
			t.Fatal(err)
		}
		target := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(fresh), "task")
		next := task.NewTaskServiceCreateTaskCommand(target, tasks.Task.Create)
		if _, v, err := target.State(ctx, "id"); err != nil || v != 0 {
			t.Fatalf("state: %d, %v", v, err)
		}
		res, err := next.Execute(ctx, req)
		if prepared {
			if urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
				t.Errorf("prepared request: %v", err)
			}
		} else if err != nil || res.Version != 1 {
			t.Errorf("plain request: %+v, %v", res, err)
		}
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
