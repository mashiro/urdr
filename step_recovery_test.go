package urdr_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/urdrtest"
)

// damagedShard answers about one shard as a Cell with a damaged lane does.
type damagedShard struct {
	*urdrtest.Cluster
	shard int // allShards is every one
}

const allShards = -1

func (c damagedShard) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	if j, err := c.ShardOf(r.GetPosition()); err != nil || j == c.shard || c.shard == allShards {
		return nil, connect.NewError(connect.CodeDataLoss, "the lane is damaged")
	}
	return c.Cluster.PassedEvent(ctx, r)
}

// The steps that a crash left on the other shards must not wait for an operator.
func TestStepRecoveryGoesOnBesideADamagedLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		c := damagedShard{Cluster: urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 4})}
		// steps runs an App until nothing is left to do.
		steps := func(cell urdr.Cell, work func(create func() string)) {
			app, s := taskApp(cell)
			urdr.On(urdr.NewAction(app, "notifications"), s, (*task.TaskEvent).GetCreated, "mail", func(ctx context.Context, a urdr.ActionContext, _ *task.Created) error {
				return urdr.Step(ctx, a, "send", func(context.Context) error { return nil })
			})
			create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			run, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() { defer close(done); app.Run(run) }()
			defer func() { cancel(); <-done }()
			work(func() string {
				out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build())
				if err != nil {
					t.Fatal(err)
				}
				return tokens.End(t, out.Token)
			})
			// A damaged lane delays the next grant of the group.
			time.Sleep(time.Minute)
			synctest.Wait()
		}
		shards := map[int]bool{}
		steps(damagedShard{c.Cluster, allShards}, func(create func() string) {
			for len(shards) < 4 {
				j, err := c.ShardOf(create())
				if err != nil {
					t.Fatal(err)
				}
				shards[j] = true
			}
		})
		left := func(j int) int {
			t.Helper()
			found, err := cellstate.Scan(ctx, c, j, cellstate.ActionStepRoot("mail"), "", 100)
			if err != nil {
				t.Fatal(err)
			}
			return len(found)
		}
		for j := range shards {
			if left(j) == 0 {
				t.Fatalf("shard %d lost its steps too early", j)
			}
		}
		steps(c, func(func() string) {})
		for j := range shards {
			if kept := left(j) > 0; kept != (j == c.shard) {
				t.Errorf("shard %d has steps: %v", j, kept)
			}
		}
	})
}

type loseStepAck struct{ urdr.Cell }

func (c loseStepAck) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	_, err := c.Cell.Ack(ctx, r)
	if err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeUnavailable, "lost ack")
}

func TestActionStepCleanupAfterLostAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
		ctx := t.Context()
		check := func(want int) {
			t.Helper()
			left, err := cellstate.Scan(ctx, c, 0, cellstate.ActionStepRoot("mail"), "", 10)
			if err != nil || len(left) != want {
				t.Fatalf("want %d steps, got %d (%v)", want, len(left), err)
			}
		}
		for i, cell := range []urdr.Cell{loseStepAck{c}, c} {
			app, s := taskApp(cell)
			a := urdr.NewAction(app, "notifications")
			urdr.On(a, s, (*task.TaskEvent).GetCreated, "mail", func(ctx context.Context, a urdr.ActionContext, _ *task.Created) error {
				return urdr.Step(ctx, a, "send", func(context.Context) error { return nil })
			})
			create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			run, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() { defer close(done); app.Run(run) }()
			synctest.Wait()
			if i == 0 {
				out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "test"}.Build())
				if err != nil {
					t.Fatal(err)
				}
				if err := a.Await(ctx, out.Token); err != nil {
					t.Fatal(err)
				}
			}
			synctest.Wait()
			cancel()
			<-done
			check(1 - i)
		}
	})
}
