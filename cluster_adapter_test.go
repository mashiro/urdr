package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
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

type stubPullCluster struct {
	urdrv1connect.ClusterServiceClient
	records []*v1.ClusterRecord
	pulls   atomic.Int32
	acks    atomic.Int32
}

func (*stubPullCluster) StreamTypes() []string       { return []string{"task"} }
func (*stubPullCluster) Check(context.Context) error { return nil }

func (s *stubPullCluster) Pull(ctx context.Context, _ *v1.PullRequest) (*v1.PullResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s.pulls.Add(1)
	if s.acks.Load() > 0 {
		return v1.PullResponse_builder{}.Build(), nil
	}
	return v1.PullResponse_builder{GrantId: "g1", Records: s.records}.Build(), nil
}

func (s *stubPullCluster) Ack(context.Context, *v1.AckRequest) (*v1.AckResponse, error) {
	s.acks.Add(1)
	return v1.AckResponse_builder{}.Build(), nil
}

func mustTaskRecord(t *testing.T, pos string, ver uint64, title string) *v1.ClusterRecord {
	t.Helper()
	data, err := proto.Marshal(task.TaskEvent_builder{
		Created: task.Created_builder{Title: title}.Build(),
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return v1.ClusterRecord_builder{
		StreamType: "task",
		StreamId:   "1",
		Version:    ver,
		Position:   store.ScopePosition("src1", pos),
		Event:      v1.DecidedEvent_builder{EventCase: "created", Data: data}.Build(),
	}.Build()
}

func TestRemoteObserveBatchSkipDoesNotAckOrBusyLoop(t *testing.T) {
	for _, tc := range []struct {
		name    string
		records []*v1.ClusterRecord
	}{
		{
			name:    "single_record",
			records: []*v1.ClusterRecord{mustTaskRecord(t, "0:1", 1, "one")},
		},
		{
			name: "multi_record",
			records: []*v1.ClusterRecord{
				mustTaskRecord(t, "0:1", 1, "one"),
				mustTaskRecord(t, "0:2", 2, "two"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stub := &stubPullCluster{records: tc.records}
				app := urdr.ConnectClient(stub)
				stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
				r := urdr.NewReactor(app, "batch")
				var calls atomic.Int32
				urdr.ObserveBatch(r, stream, func(_ context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
					calls.Add(1)
					return urdr.Skip(errors.New("poison"))
				})

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})
				go func() { defer close(done); app.Run(ctx) }()

				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
				cancel()
				<-done

				if calls.Load() == 0 {
					t.Fatal("ObserveBatch handler was never called")
				}
				if got := stub.acks.Load(); got != 0 {
					t.Errorf("Ack called %d times on Skip, want 0", got)
				}
				if got := stub.pulls.Load(); got > 10 {
					t.Errorf("Pull called %d times in 100ms, indicates busy loop", got)
				}
				if r.Err() == nil {
					t.Error("reactor Err() is nil after ObserveBatch Skip failure, want error")
				}
			})
		})
	}
}

func TestRemoteObserveTracksErrorAndClearsOnRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stub := &stubPullCluster{records: []*v1.ClusterRecord{mustTaskRecord(t, "0:1", 1, "one")}}
		app := urdr.ConnectClient(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "single")
		var fail atomic.Bool
		var calls atomic.Int32
		fail.Store(true)
		urdr.Observe(r, stream, func(_ context.Context, _ urdr.Delivery[*task.TaskEvent]) error {
			calls.Add(1)
			if fail.Load() {
				return urdr.Skip(errors.New("temporary"))
			}
			return nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.Run(ctx) }()

		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if calls.Load() == 0 {
			t.Fatal("Observe handler was never called")
		}
		if stub.acks.Load() != 0 {
			t.Fatalf("Ack called %d times while failing, want 0", stub.acks.Load())
		}
		if r.Err() == nil {
			t.Fatal("r.Err() is nil while failing, want error")
		}

		fail.Store(false)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		cancel()
		<-done

		if stub.acks.Load() == 0 {
			t.Fatal("Ack was not called after recovery")
		}
		if r.Err() != nil {
			t.Fatalf("r.Err() = %v after recovery, want nil", r.Err())
		}
	})
}

func TestRemoteObserveBatchDecodeErrorDoesNotAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bad := v1.ClusterRecord_builder{
			StreamType: "task",
			StreamId:   "1",
			Version:    1,
			Position:   store.ScopePosition("src1", "0:1"),
			Event:      v1.DecidedEvent_builder{EventCase: "created", Data: []byte{0xff, 0xff}}.Build(),
		}.Build()
		stub := &stubPullCluster{records: []*v1.ClusterRecord{bad}}
		app := urdr.ConnectClient(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "decode")
		urdr.ObserveBatch(r, stream, func(_ context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
			return nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.Run(ctx) }()

		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		cancel()
		<-done

		if stub.acks.Load() != 0 {
			t.Fatalf("Ack called %d times on decode error, want 0", stub.acks.Load())
		}
		if r.Err() == nil {
			t.Fatal("r.Err() is nil on decode error, want error")
		}
	})
}

func TestRemoteWithGiveUpAfterPanics(t *testing.T) {
	app := urdr.Connect("http://unused", nil)
	defer func() {
		if recover() == nil {
			t.Fatal("NewReactor with WithGiveUpAfter on connected App did not panic")
		}
	}()
	urdr.NewReactor(app, "r", urdr.WithGiveUpAfter(time.Second))
}
