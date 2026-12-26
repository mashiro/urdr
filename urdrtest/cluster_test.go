package urdrtest_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/urdrtest"
)

func TestInvalidStreamType(t *testing.T) {
	ctx := t.Context()
	c := urdrtest.NewCluster()
	const typ = "bad\x00type"
	check := func(err error) {
		t.Helper()
		if e, ok := errors.AsType[*connect.Error](err); !ok || e.Code() != connect.CodeInvalidArgument || e.Message() != "invalid stream type" {
			t.Errorf("got %v, want InvalidArgument for an invalid stream type", err)
		}
	}
	_, err := c.CaptureReplay(ctx, urdrv1.CaptureReplayRequest_builder{StreamType: typ}.Build())
	check(err)
	_, err = c.ReadReplay(ctx, urdrv1.ReadReplayRequest_builder{StreamType: typ}.Build())
	check(err)
	_, err = c.ReadLatest(ctx, urdrv1.ReadLatestRequest_builder{StreamType: typ}.Build())
	check(err)
	_, err = c.ListStreams(ctx, urdrv1.Inspection_ListStreamsRequest_builder{StreamType: typ}.Build())
	check(err)
}

func TestClusterEndToEnd(t *testing.T) {
	ctx := t.Context()
	cl := urdrtest.NewCluster()
	app := urdr.New(cl)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	stream.SnapshotEvery(2, "task-v1")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	rename := task.NewTaskServiceRenameTaskCommand(stream, tasks.Task.Rename)

	var mu sync.Mutex
	var renamedTitles []string
	r := urdr.NewView(app, "renames")
	urdr.ObserveTo(r, stream, (*task.TaskEvent).GetRenamed, func(_ context.Context, d urdr.Delivery[*task.TaskEvent], ev *task.Renamed) error {
		mu.Lock()
		renamedTitles = append(renamedTitles, d.ID+":"+ev.GetTitle())
		mu.Unlock()
		return nil
	})

	var batchSeen int
	rb := urdr.NewView(app, "all-batch")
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
	coldApp := urdr.New(cl, urdr.WithStateCache(0))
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

	// urdrtest.Settle + App.Status + Await work seamlessly on CellStatus clients.
	urdrtest.Settle(t, app)
	if err := r.Await(ctx, res3.Token); err != nil {
		t.Fatalf("Await = %v", err)
	}
	st, err := ops.ReadStatus(ctx, app)
	if err != nil || len(st.Groups) != 2 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	for _, p := range st.Groups {
		if p.TotalEvents != 3 || p.Behind != 0 {
			t.Fatalf("unexpected group progress: %+v", p)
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

type memPublisher struct {
	mu   sync.Mutex
	msgs []publish.Message
}

func (p *memPublisher) Publish(_ context.Context, msgs []publish.Message) error {
	p.mu.Lock()
	p.msgs = append(p.msgs, msgs...)
	p.mu.Unlock()
	return nil
}

func (p *memPublisher) snapshot() []publish.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]publish.Message, len(p.msgs))
	copy(out, p.msgs)
	return out
}

func TestClusterCrossCellSagaAndRelay(t *testing.T) {
	ctx := urdr.WithCorrelationID(urdr.WithActor(t.Context(), "source-actor"), "corr-42")

	// Two independent cells: sourceCell drives targetCell with an Action,
	// and publishes outbox events through a broker relay.
	sourceApp := urdr.New(urdrtest.NewCluster())
	sourceTasks := urdr.NewStream[tasks.Task, *task.TaskEvent](sourceApp, "task")
	srcCreate := task.NewTaskServiceCreateTaskCommand(sourceTasks, tasks.Task.Create)
	srcRename := task.NewTaskServiceRenameTaskCommand(sourceTasks, tasks.Task.Rename)

	targetApp := urdr.New(urdrtest.NewCluster())
	targetTasks := urdr.NewStream[tasks.Task, *task.TaskEvent](targetApp, "task")
	tgtCreate := task.NewTaskServiceCreateTaskCommand(targetTasks,
		func(state tasks.Task, ctx context.Context, req *task.CreateTaskRequest) ([]*task.TaskEvent, error) {
			if actor := urdr.ActorFrom(ctx); actor != "source-actor" {
				t.Errorf("target command actor = %q", actor)
			}
			return state.Create(ctx, req)
		})

	// Pre-create "conflict" in targetCell so the saga hits AlreadyExists and compensates.
	if _, err := tgtCreate.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "conflict", Title: "taken"}.Build()); err != nil {
		t.Fatal(err)
	}

	var remoteMu sync.Mutex
	var remoteCmdIDs []string
	remoteNotify := task.NewTaskServiceCreateTaskRemote(
		sourceApp,
		urdrtest.Destination(func(_ context.Context, req *task.CreateTaskRequest) (*task.CreateTaskResponse, error) {
			remoteMu.Lock()
			remoteCmdIDs = append(remoteCmdIDs, req.GetCommandId())
			remoteMu.Unlock()
			return task.CreateTaskResponse_builder{TaskId: req.GetTaskId()}.Build(), nil
		}),
	)

	mirror := urdr.NewRemoteCommand[*task.CreateTaskRequest, *task.CreateTaskResponse](sourceApp, "mirror", "/tasks.v1.TaskService/CreateTask",
		urdrtest.Destination(func(ctx context.Context, req *task.CreateTaskRequest) (*task.CreateTaskResponse, error) {
			res, err := tgtCreate.Execute(ctx, req)
			if err != nil {
				return nil, err
			}
			return task.CreateTaskResponse_builder{TaskId: res.ID}.Build(), nil
		}), (*task.CreateTaskRequest).GetCommandId, (*task.CreateTaskRequest).SetCommandId)

	var effectKeys []string
	var effectMu sync.Mutex
	saga := urdr.NewAction(sourceApp, "mirror-saga")
	urdr.On(saga, sourceTasks, (*task.TaskEvent).GetCreated, "mirror", func(ctx context.Context, d urdr.ActionContext, ev *task.Created) error {
		k1 := d.Effect("step-a")
		k2 := d.Effect("step-a")
		k3 := d.Effect("step-b")
		if k1 != k2 || k1 == k3 {
			t.Errorf("Effect mismatch: %q vs %q vs %q", k1, k2, k3)
		}
		effectMu.Lock()
		effectKeys = append(effectKeys, k1)
		effectMu.Unlock()

		// The Cell of the command does not know the event.
		if _, _, err := tgtCreate.Send(ctx, d, "other-cell", task.CreateTaskRequest_builder{TaskId: d.ID}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "RemoteCommand") {
			t.Errorf("a command of another Cell = %v, want FailedPrecondition", err)
		}
		decided, err := mirror.Send(ctx, d, "mirror", task.CreateTaskRequest_builder{
			TaskId: d.ID, Title: "mirror:" + ev.GetTitle(),
		}.Build())
		if err != nil {
			return err
		}
		if decided.GetOutcome() == urdrv1.Decision_OUTCOME_REJECTED {
			// Explicit compensation back on sourceCell when targetCell rejects.
			_, compRej, compErr := srcRename.Send(ctx, d, "compensate", task.RenameTaskRequest_builder{
				TaskId: d.ID, Title: "compensated",
			}.Build())
			if compErr != nil {
				return compErr
			}
			if compRej != nil {
				return compRej
			}
			return nil
		}
		// RemoteCommand.Send does not change the caller's request.
		orig := task.CreateTaskRequest_builder{TaskId: d.ID, Title: ev.GetTitle()}.Build()
		if err := remoteNotify.SendAccepted(ctx, d, "notify", orig); err != nil {
			t.Errorf("RemoteCommand.SendAccepted = %v", err)
		}
		if orig.GetCommandId() != "" {
			t.Errorf("RemoteCommand.SendAccepted mutated caller request CommandId=%q", orig.GetCommandId())
		}
		return nil
	})

	pub := &memPublisher{}
	relay := urdr.NewRelay(sourceApp, "broker", pub)
	urdr.Publish(relay, sourceTasks)

	urdrtest.Run(t, sourceApp)

	resOK, err := srcCreate.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "ok-1", Title: "hello"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	resConflict, err := srcCreate.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "conflict", Title: "dup"}.Build())
	if err != nil {
		t.Fatal(err)
	}

	urdrtest.Settle(t, sourceApp)
	if err := relay.Await(ctx, resConflict.Token); err != nil {
		t.Fatalf("relay.Await = %v", err)
	}

	// Verify mirror succeeded in targetCell with CorrelationID and Actor propagated.
	mirrored, ver, err := targetTasks.State(ctx, "ok-1")
	if err != nil || ver != 1 || mirrored.Title != "mirror:hello" {
		t.Fatalf("mirrored = %+v ver=%d err=%v", mirrored, ver, err)
	}
	hist, err := targetTasks.History(ctx, "ok-1", 0, 10)
	if err != nil || len(hist.Events) != 1 || hist.Events[0].Metadata.CorrelationID != "corr-42" || hist.Events[0].Metadata.Actor != "source-actor" {
		t.Fatalf("target metadata = %+v, %v", hist, err)
	}

	// Verify compensation ran in sourceCell for the rejected target command.
	comp, cver, err := sourceTasks.State(ctx, "conflict")
	if err != nil || cver != 2 || comp.Title != "compensated" {
		t.Fatalf("compensated = %+v ver=%d err=%v", comp, cver, err)
	}

	// Verify remoteNotify got a deterministic non-empty command ID.
	remoteMu.Lock()
	if len(remoteCmdIDs) != 1 || remoteCmdIDs[0] == "" {
		t.Fatalf("remoteCmdIDs = %v, want 1 non-empty ID", remoteCmdIDs)
	}
	remoteMu.Unlock()

	// Verify broker relay published all 3 source events with scoped positions as Message.ID and Event.position.
	msgs := pub.snapshot()
	if len(msgs) != 3 {
		t.Fatalf("published %d messages, want 3", len(msgs))
	}
	if msgs[0].ID != tokens.End(t, resOK.Token) || msgs[0].Key != "task-ok-1" {
		t.Fatalf("msg[0] = ID=%q Key=%q, want ID=%q Key=task-ok-1", msgs[0].ID, msgs[0].Key, tokens.End(t, resOK.Token))
	}
	var ev urdrv1.Event
	if err := proto.Unmarshal(msgs[0].Value, &ev); err != nil {
		t.Fatalf("unmarshal published event = %v", err)
	}
	if ev.GetPosition() != tokens.End(t, resOK.Token) || ev.GetStreamId() != "ok-1" {
		t.Fatalf("published Event = key=%q stream=%q, want %q ok-1", ev.GetPosition(), ev.GetStreamId(), tokens.End(t, resOK.Token))
	}
}
