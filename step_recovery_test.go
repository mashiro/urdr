package urdr_test

import (
	"context"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/urdrtest"
)

// haltedShard answers about one shard as a Cell with a halted lane does.
type haltedShard struct {
	*urdrtest.Cluster
	shard int
}

func (c haltedShard) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	if j, err := c.ShardOf(r.GetPosition()); err != nil || j == c.shard {
		return nil, connect.NewError(connect.CodeDataLoss, "subscriber lane halted")
	}
	return c.Cluster.PassedEvent(ctx, r)
}

// The steps that a crash left on the other shards must not wait for an operator.
func TestStepRecoveryGoesOnBesideAHaltedLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		c := haltedShard{Cluster: urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 4})}
		app, s := taskApp(c)
		observeNothing(urdr.NewReactor(app, "mail", urdr.WithStart(urdr.FromNow())), s)
		create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
		positions := map[int]string{}
		for len(positions) < 4 {
			out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build())
			if err != nil {
				t.Fatal(err)
			}
			position := tokens.End(t, out.Token)
			j, err := c.ShardOf(position)
			if err != nil {
				t.Fatal(err)
			}
			positions[j] = position
		}
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		for j, position := range positions {
			if err := cellstate.Apply(ctx, c, j, cellstate.Put(cellstate.StepPrefix("mail", position)+"pay", "done", 0)); err != nil {
				t.Fatal(err)
			}
		}
		urdrtest.Run(t, app)
		synctest.Wait()
		for j := range positions {
			left, err := cellstate.Scan(ctx, c, j, cellstate.StepRoot("mail"), "", 1)
			if err != nil || len(left) == 1 != (j == c.shard) {
				t.Errorf("shard %d has the steps %v, %v", j, left, err)
			}
		}
	})
}
