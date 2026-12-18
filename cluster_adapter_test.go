package urdr_test

import (
	"context"
	"errors"
	"testing"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type unavailableCluster struct {
	urdrv1connect.ClusterServiceClient
	err error
}

func (unavailableCluster) StreamTypes() []string         { return []string{"task"} }
func (c unavailableCluster) Check(context.Context) error { return c.err }

func TestConnectClient(t *testing.T) {
	offline := errors.New("offline")
	app := urdr.ConnectClient(unavailableCluster{err: offline})
	if err := app.Check(t.Context()); !errors.Is(err, offline) {
		t.Fatalf("Check returned %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("registered another type on the task client")
		}
	}()
	urdr.NewStream[tasks.Task, *task.TaskEvent](app, "other")
}
