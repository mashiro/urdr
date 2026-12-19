package urdrtest_test

import (
	"context"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/urdrtest"
)

func TestClusterEndToEnd(t *testing.T) {
	ctx := urdr.WithActor(t.Context(), "alice")
	cl := urdrtest.NewCluster("task")
	app := urdr.ConnectClient(cl)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	stream.SnapshotEvery(2, "task-v1")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	rename := task.NewTaskServiceRenameTaskCommand(stream, tasks.Task.Rename)

	var mu sync.Mutex
	var renamedTitles []string
	r := urdr.NewReactor(app, "renames")
	urdr.ObserveTo(r, stream, (*task.TaskEvent).GetRenamed, func(_ context.Context, d urdr.Delivery[*task.TaskEvent], ev *task.Renamed) error {
		mu.Lock()
		renamedTitles = append(renamedTitles, d.ID+":"+ev.GetTitle())
		mu.Unlock()
		return nil
	})

	var batchSeen int
	rb := urdr.NewReactor(app, "all-batch")
	urdr.ObserveBatch(rb, stream, func(_ context.Context, batch []urdr.Delivery[*task.TaskEvent]) error {
		mu.Lock()
		batchSeen += len(batch)
		mu.Unlock()
		return nil
	})

	urdrtest.Run(t, app)

	req1 := task.CreateTaskRequest_builder{TaskId: "t1", Title: "draft", CommandId: "c1"}.Build()
	res1, err := create.Execute(ctx, req1)
	if err != nil || res1.Version != 1 {
		t.Fatalf("create = %+v, %v", res1, err)
	}
	// Idempotent command replay returns the same version and token.
	replay1, err := create.Execute(ctx, req1)
	if err != nil || replay1.Version != 1 || replay1.Token != res1.Token {
		t.Fatalf("replay = %+v, %v", replay1, err)
	}
	res2, err := rename.Execute(ctx, task.RenameTaskRequest_builder{TaskId: "t1", Title: "published", CommandId: "c2"}.Build())
	if err != nil || res2.Version != 2 {
		t.Fatalf("rename = %+v, %v", res2, err)
	}
	res3, err := rename.Execute(ctx, task.RenameTaskRequest_builder{TaskId: "t1", Title: "archived", CommandId: "c3"}.Build())
	if err != nil || res3.Version != 3 {
		t.Fatalf("rename2 = %+v, %v", res3, err)
	}

	// Stream.State reads current state without magic version 0.
	coldApp := urdr.ConnectClient(cl, urdr.WithStateCache(0))
	coldStream := urdr.NewStream[tasks.Task, *task.TaskEvent](coldApp, "task")
	coldStream.SnapshotEvery(2, "task-v1")
	state, ver, err := coldStream.State(ctx, "t1")
	if err != nil || ver != 3 || state.Title != "archived" {
		t.Fatalf("State = %+v ver=%d err=%v", state, ver, err)
	}

	// History & HistoryBefore work on the in-memory cluster client.
	asc, err := coldStream.History(ctx, "t1", 0, 10)
	if err != nil || len(asc.Events) != 3 || asc.More {
		t.Fatalf("History = %+v, %v", asc, err)
	}
	desc, err := coldStream.HistoryBefore(ctx, "t1", 0, 2)
	if err != nil || len(desc.Events) != 2 || !desc.More || desc.Events[0].Version != 3 || desc.Events[1].Version != 2 {
		t.Fatalf("HistoryBefore = %+v, %v", desc, err)
	}

	// urdrtest.Settle + App.Status + Await work seamlessly on ClusterStatus clients.
	urdrtest.Settle(t, app)
	if err := r.Await(ctx, res3.Token); err != nil {
		t.Fatalf("Await = %v", err)
	}
	st, err := app.Status(ctx)
	if err != nil || len(st.Reactors) != 2 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	for _, p := range st.Reactors {
		if p.TotalEvents != 3 || p.Behind != 0 {
			t.Fatalf("unexpected reactor progress: %+v", p)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(renamedTitles) != 2 || renamedTitles[0] != "t1:published" || renamedTitles[1] != "t1:archived" {
		t.Fatalf("ObserveTo saw %v, want [t1:published t1:archived]", renamedTitles)
	}
	if batchSeen != 3 {
		t.Fatalf("ObserveBatch saw %d events, want 3", batchSeen)
	}

	// Replay returns all 3 events in order.
	var replayed []uint64
	if err := coldStream.Replay(ctx, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		replayed = append(replayed, d.Version)
		return nil
	}); err != nil {
		t.Fatalf("Replay = %v", err)
	}
	if len(replayed) != 3 || replayed[0] != 1 || replayed[1] != 2 || replayed[2] != 3 {
		t.Fatalf("replayed versions = %v, want [1 2 3]", replayed)
	}
}
