package urdr_test

import (
	"context"
	"testing"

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
