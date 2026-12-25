package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

type unavailableCluster struct {
	urdr.Cell
	err error
}

func (c unavailableCluster) Check(context.Context) error { return c.err }

func TestNew(t *testing.T) {
	offline := errors.New("offline")
	app := urdr.New(unavailableCluster{Cell: urdrtest.NewCluster(), err: offline})
	if err := app.Check(t.Context()); !errors.Is(err, offline) {
		t.Fatalf("Check returned %v", err)
	}
}

type stubPullCluster struct {
	urdr.Cell
	records []*v1.ClusterRecord
	pulls   atomic.Int32
	acks    atomic.Int32
	// blocked counts the acknowledgements that leave the shard at a failure.
	blocked atomic.Int32
}

func (*stubPullCluster) Check(context.Context) error { return nil }

func (s *stubPullCluster) PullDelivery(ctx context.Context, _ *v1.PullDeliveryRequest) (*v1.PullDeliveryResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s.pulls.Add(1)
	// A Cell backs off from the failure.
	if s.acks.Load() > 0 || s.pulls.Load()%2 == 0 {
		return &v1.PullDeliveryResponse{}, nil
	}
	return v1.PullDeliveryResponse_builder{Grant: v1.PullResponse_builder{GrantId: "g1", Records: s.records}.Build()}.Build(), nil
}

func (s *stubPullCluster) Ack(_ context.Context, r *v1.AckRequest) (*v1.AckResponse, error) {
	if r.HasBlocked() && r.GetThroughPosition() == "" && len(r.GetPark()) == 0 {
		s.blocked.Add(1)
		return v1.AckResponse_builder{}.Build(), nil
	}
	s.acks.Add(1)
	return v1.AckResponse_builder{}.Build(), nil
}

// stubPosition is the nth event on shard 0 of a stubbed log.
func stubPosition(n int) string {
	return store.Position{Source: "src1", Epoch: "e", Key: fmt.Sprintf("%06d", n)}.String()
}

func stubPlace(position string) (n uint64) {
	at, _ := store.ParsePosition(position)
	_, _ = fmt.Sscanf(at.Key, "%d", &n)
	return n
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
		Position:   pos,
		Event:      v1.DecidedEvent_builder{EventCase: "created", Data: data}.Build(),
	}.Build()
}

func TestRemoteObserveBatchFailureDoesNotAckOrBusyLoop(t *testing.T) {
	for _, tc := range []struct {
		name    string
		records []*v1.ClusterRecord
	}{
		{
			name:    "single_record",
			records: []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "one")},
		},
		{
			name: "multi_record",
			records: []*v1.ClusterRecord{
				mustTaskRecord(t, stubPosition(1), 1, "one"),
				mustTaskRecord(t, stubPosition(2), 2, "two"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stub := &stubPullCluster{Cell: urdrtest.NewCluster(), records: tc.records}
				app := urdr.New(stub)
				stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
				r := urdr.NewReactor(app, "batch")
				var calls atomic.Int32
				urdr.ObserveBatch(r, stream, func(_ context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
					calls.Add(1)
					return errors.New("poison")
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
					t.Errorf("Ack called %d times on failure, want 0", got)
				}
				if got := stub.pulls.Load(); got > 10 {
					t.Errorf("Pull called %d times in 100ms, indicates busy loop", got)
				}
				if stub.blocked.Load() == 0 {
					t.Error("the failure was not reported")
				}
				if r.Err() == nil {
					t.Error("reactor Err() is nil after ObserveBatch failure, want error")
				}
			})
		})
	}
}

func TestRemoteObserveTracksErrorAndClearsOnRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stub := &stubPullCluster{Cell: urdrtest.NewCluster(), records: []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "one")}}
		app := urdr.New(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "single")
		var fail atomic.Bool
		var calls atomic.Int32
		fail.Store(true)
		urdr.Observe(r, stream, func(_ context.Context, _ urdr.Delivery[*task.TaskEvent]) error {
			calls.Add(1)
			if fail.Load() {
				return errors.New("temporary")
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
			Position:   stubPosition(1),
			Event:      v1.DecidedEvent_builder{EventCase: "created", Data: []byte{0xff, 0xff}}.Build(),
		}.Build()
		stub := &stubPullCluster{Cell: urdrtest.NewCluster(), records: []*v1.ClusterRecord{bad}}
		app := urdr.New(stub)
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

type stubRenewCluster struct {
	urdr.Cell
	records        []*v1.ClusterRecord
	abortRenew     bool
	failRenewCount int32 // <0 fails all renewals with Unavailable; >0 fails first N
	renews         atomic.Int32
	acks           atomic.Int32
	mu             sync.Mutex
	ackedGrants    []string
}

func (*stubRenewCluster) Check(context.Context) error { return nil }

func (s *stubRenewCluster) PullDelivery(ctx context.Context, _ *v1.PullDeliveryRequest) (*v1.PullDeliveryResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.acks.Load() > 0 {
		return &v1.PullDeliveryResponse{}, nil
	}
	return v1.PullDeliveryResponse_builder{Grant: v1.PullResponse_builder{GrantId: "g-0", Records: s.records}.Build()}.Build(), nil
}

func (s *stubRenewCluster) RenewGrant(_ context.Context, req *v1.RenewGrantRequest) (*v1.RenewGrantResponse, error) {
	n := s.renews.Add(1)
	if s.abortRenew {
		return nil, connect.NewError(connect.CodeAborted, "grant lost")
	}
	if s.failRenewCount < 0 || n <= s.failRenewCount {
		return nil, connect.NewError(connect.CodeUnavailable, "transient renew failure")
	}
	return v1.RenewGrantResponse_builder{GrantId: fmt.Sprintf("g-%d", n)}.Build(), nil
}

func (s *stubRenewCluster) Ack(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	s.mu.Lock()
	s.ackedGrants = append(s.ackedGrants, req.GetGrantId())
	s.mu.Unlock()
	s.acks.Add(1)
	return v1.AckResponse_builder{}.Build(), nil
}

func TestRemoteObserverRenewsGrantAndUpdatesAckID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stub := &stubRenewCluster{Cell: urdrtest.NewCluster(), records: []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "slow")}}
		app := urdr.New(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "slow-sub")
		urdr.ObserveBatch(r, stream, func(ctx context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
			select {
			case <-time.After(9 * time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.Run(ctx) }()

		time.Sleep(10 * time.Second)
		synctest.Wait()
		cancel()
		<-done

		if stub.renews.Load() < 2 {
			t.Fatalf("RenewGrant called %d times during 9s handler, want >= 2", stub.renews.Load())
		}
		if stub.acks.Load() != 1 {
			t.Fatalf("Ack called %d times, want 1", stub.acks.Load())
		}
		if got := stub.ackedGrants[0]; got == "g-0" {
			t.Fatalf("Ack used stale initial grant ID %q, want renewed grant ID", got)
		}
	})
}

func TestRemoteObserverCancelsBatchWhenRenewalAborts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stub := &stubRenewCluster{Cell: urdrtest.NewCluster(), records: []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "aborted")}, abortRenew: true}
		app := urdr.New(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "abort-sub")
		var canceled atomic.Bool
		urdr.ObserveBatch(r, stream, func(ctx context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
			select {
			case <-time.After(15 * time.Second):
				return nil
			case <-ctx.Done():
				canceled.Store(true)
				return ctx.Err()
			}
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.Run(ctx) }()

		time.Sleep(6 * time.Second)
		synctest.Wait()
		cancel()
		<-done

		if !canceled.Load() {
			t.Fatal("handler context was not canceled when RenewGrant returned Aborted")
		}
		if stub.acks.Load() != 0 {
			t.Fatalf("Ack called %d times after renewal abort, want 0", stub.acks.Load())
		}
	})
}

type stubHistoryReplayCluster struct {
	urdr.Cell
	mu          sync.Mutex
	records     []*v1.ClusterRecord
	readAfter   []uint64
	pageCalls   int
	commitCount int
}

func (*stubHistoryReplayCluster) Identity(context.Context, *v1.IdentityRequest) (*v1.IdentityResponse, error) {
	return v1.IdentityResponse_builder{Source: "src1", Epoch: "e"}.Build(), nil
}

func (*stubHistoryReplayCluster) Check(context.Context) error { return nil }

func (*stubHistoryReplayCluster) PositionInfo() *v1.PositionInfo {
	return logposition.New("src1", 1, logposition.Started("e")).PositionInfo()
}

func (s *stubHistoryReplayCluster) ReadHistory(_ context.Context, req *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readAfter = append(s.readAfter, req.GetAfterVersion())
	var filtered []*v1.ClusterRecord
	for _, r := range s.records {
		if r.GetStreamId() == req.GetStreamId() {
			filtered = append(filtered, r)
		}
	}
	var out []*v1.ClusterRecord
	for _, r := range filtered {
		if r.GetVersion() <= req.GetAfterVersion() {
			continue
		}
		out = append(out, r)
	}
	through := uint64(len(filtered))
	return v1.ReadHistoryResponse_builder{Records: out, ThroughVersion: through}.Build(), nil
}

func (s *stubHistoryReplayCluster) ReadStreamPage(_ context.Context, req *v1.ReadStreamPageRequest) (*v1.ReadStreamPageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pageCalls++
	var filtered []*v1.ClusterRecord
	for _, r := range s.records {
		if r.GetStreamId() == req.GetStreamId() {
			filtered = append(filtered, r)
		}
	}
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 256 {
		limit = 256
	}
	if req.GetReverse() {
		var out []*v1.ClusterRecord
		for i := len(filtered) - 1; i >= 0; i-- {
			if req.GetBeforeVersion() > 0 && filtered[i].GetVersion() >= req.GetBeforeVersion() {
				continue
			}
			out = append(out, filtered[i])
			if len(out) > limit {
				break
			}
		}
		more := len(out) > limit
		if more {
			out = out[:limit]
		}
		return v1.ReadStreamPageResponse_builder{Records: out, More: more}.Build(), nil
	}
	var out []*v1.ClusterRecord
	for _, r := range filtered {
		if r.GetVersion() <= req.GetAfterVersion() {
			continue
		}
		if req.GetBeforeVersion() > 0 && r.GetVersion() >= req.GetBeforeVersion() {
			continue
		}
		out = append(out, r)
		if len(out) > limit {
			break
		}
	}
	more := len(out) > limit
	if more {
		out = out[:limit]
	}
	return v1.ReadStreamPageResponse_builder{Records: out, More: more}.Build(), nil
}

func (s *stubHistoryReplayCluster) CommitDecision(_ context.Context, req *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitCount++
	ver := req.GetExpectedVersion()
	var lastPos string
	for _, ev := range req.GetEvents() {
		ver++
		lastPos = stubPosition(len(s.records) + 1)
		s.records = append(s.records, v1.ClusterRecord_builder{
			StreamType: req.GetStreamType(),
			StreamId:   req.GetStreamId(),
			Version:    ver,
			Position:   lastPos,
			Command:    req.GetCommand(),
			Event:      ev,
		}.Build())
	}
	return v1.CommitDecisionResponse_builder{Version: ver, Token: lastPos}.Build(), nil
}

func (s *stubHistoryReplayCluster) CaptureReplay(_ context.Context, _ *v1.CaptureReplayRequest) (*v1.CaptureReplayResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.records) == 0 {
		return v1.CaptureReplayResponse_builder{}.Build(), nil
	}
	return v1.CaptureReplayResponse_builder{Cuts: []*v1.ReplayCut{
		v1.ReplayCut_builder{Source: "src1", Shard: 0, EndPosition: stubPosition(len(s.records))}.Build(),
	}}.Build(), nil
}

func (s *stubHistoryReplayCluster) ReadReplay(_ context.Context, req *v1.ReadReplayRequest) (*v1.ReadReplayResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var after uint64
	if req.GetAfterPosition() != "" {
		after = stubPlace(req.GetAfterPosition())
	}
	end := stubPlace(req.GetEndPosition())
	var out []*v1.ClusterRecord
	var last uint64
	for i, r := range s.records {
		seq := uint64(i + 1)
		if seq <= after || seq > end {
			continue
		}
		out = append(out, r)
		last = seq
		if len(out) >= 2 {
			break
		}
	}
	done := len(out) == 0 || last >= end
	next := req.GetEndPosition()
	if last > 0 {
		next = stubPosition(int(last))
	}
	return v1.ReadReplayResponse_builder{Records: out, NextPosition: next, Done: done}.Build(), nil
}

func TestRemoteHistoryReplayAndPostCommitCache(t *testing.T) {
	stub := &stubHistoryReplayCluster{Cell: urdrtest.NewCluster()}
	app := urdr.New(stub)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	create := urdr.NewCommand(stream, (*task.CreateTaskRequest).GetTaskId, tasks.Task.Create)
	ctx := t.Context()

	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "t1", Title: "first"}.Build()); err != nil {
		t.Fatal(err)
	}
	// Second read on t1 must ask ReadHistory with AfterVersion=1 thanks to post-commit caching.
	if _, ver, err := stream.StateAt(ctx, "t1", 0); err != nil || ver != 1 {
		t.Fatalf("StateAt = %d, %v", ver, err)
	}
	if len(stub.readAfter) < 2 || stub.readAfter[len(stub.readAfter)-1] != 1 {
		t.Fatalf("post-commit cache missed: readAfter = %v, want last=1", stub.readAfter)
	}

	// Add more tasks for History/HistoryBefore/Replay checks.
	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "t2", Title: "second"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "t3", Title: "third"}.Build()); err != nil {
		t.Fatal(err)
	}

	// History with math.MaxInt must not overflow and must stop in 1 RPC (no trailing empty RPC).
	stub.pageCalls = 0
	hist, err := stream.History(ctx, "t1", 0, math.MaxInt)
	if err != nil || len(hist.Events) != 1 || hist.More || hist.Next != 1 || stub.pageCalls != 1 {
		t.Fatalf("History = %+v, calls=%d, err=%v", hist, stub.pageCalls, err)
	}
	rev, err := stream.HistoryBefore(ctx, "t1", 0, 10)
	if err != nil || len(rev.Events) != 1 || rev.More || rev.Next != 1 {
		t.Fatalf("HistoryBefore = %+v, %v", rev, err)
	}

	var replayed []string
	if err := stream.Replay(ctx, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		replayed = append(replayed, d.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 3 || replayed[0] != "t1" || replayed[1] != "t2" || replayed[2] != "t3" {
		t.Fatalf("Replay IDs = %v, want [t1 t2 t3]", replayed)
	}
}

type stubSnapshotCluster struct {
	urdr.Cell
	mu            sync.Mutex
	records       []*v1.ClusterRecord
	snapshot      *v1.StreamSnapshot
	corruptSnap   bool
	readCalls     int
	readSnapState []string
}

func (*stubSnapshotCluster) Check(context.Context) error { return nil }

func (s *stubSnapshotCluster) ReadHistory(_ context.Context, req *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readCalls++
	s.readSnapState = append(s.readSnapState, req.GetSnapshotStateVersion())
	through := uint64(len(s.records))
	if req.GetThroughVersion() > 0 && req.GetThroughVersion() < through {
		through = req.GetThroughVersion()
	}
	after := req.GetAfterVersion()
	var snap *v1.StreamSnapshot
	if after == 0 && req.GetSnapshotStateVersion() != "" && s.snapshot != nil && s.snapshot.GetStateVersion() == req.GetSnapshotStateVersion() && s.snapshot.GetVersion() <= through {
		snap = proto.CloneOf(s.snapshot)
		if s.corruptSnap {
			snap.SetData([]byte("not-valid-json"))
		}
		after = snap.GetVersion()
	}
	var out []*v1.ClusterRecord
	for _, r := range s.records {
		if r.GetVersion() > after && r.GetVersion() <= through {
			out = append(out, r)
		}
	}
	res := v1.ReadHistoryResponse_builder{ThroughVersion: through, Records: out}.Build()
	if snap != nil {
		res.SetSnapshot(snap)
	}
	return res, nil
}

func (s *stubSnapshotCluster) CommitDecision(_ context.Context, req *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ver := req.GetExpectedVersion()
	var lastPos string
	for _, ev := range req.GetEvents() {
		ver++
		lastPos = stubPosition(len(s.records) + 1)
		s.records = append(s.records, v1.ClusterRecord_builder{
			StreamType: req.GetStreamType(),
			StreamId:   req.GetStreamId(),
			Version:    ver,
			Position:   lastPos,
			Command:    req.GetCommand(),
			Event:      ev,
		}.Build())
	}
	if req.HasSnapshot() {
		s.snapshot = proto.CloneOf(req.GetSnapshot())
	}
	return v1.CommitDecisionResponse_builder{Version: ver, Token: lastPos}.Build(), nil
}

func TestRemoteSnapshotPersistenceAndCorruptFallback(t *testing.T) {
	stub := &stubSnapshotCluster{Cell: urdrtest.NewCluster()}
	writer := urdr.New(stub)
	ws := urdr.NewStream[tasks.Task, *task.TaskEvent](writer, "task")
	ws.SnapshotEvery(2, "task-v1")
	create := urdr.NewCommand(ws, (*task.CreateTaskRequest).GetTaskId, tasks.Task.Create)
	rename := urdr.NewCommand(ws, (*task.RenameTaskRequest).GetTaskId, tasks.Task.Rename)
	ctx := t.Context()

	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "t1", Title: "v1"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := rename.Execute(ctx, task.RenameTaskRequest_builder{TaskId: "t1", Title: "v2"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := rename.Execute(ctx, task.RenameTaskRequest_builder{TaskId: "t1", Title: "v3"}.Build()); err != nil {
		t.Fatal(err)
	}
	if stub.snapshot == nil || stub.snapshot.GetVersion() != 2 || stub.snapshot.GetStateVersion() != "task-v1" {
		t.Fatalf("persisted snapshot = %v, want version 2 task-v1", stub.snapshot)
	}

	// Cold reader (cache disabled) loads snapshot@2 + 1 tail event in 1 RPC.
	stub.readCalls = 0
	stub.readSnapState = nil
	cold := urdr.New(stub, urdr.WithStateCache(0))
	cs := urdr.NewStream[tasks.Task, *task.TaskEvent](cold, "task")
	cs.SnapshotEvery(2, "task-v1")
	state, ver, err := cs.StateAt(ctx, "t1", 0)
	if err != nil || ver != 3 || state.Title != "v3" {
		t.Fatalf("cold StateAt = %+v ver=%d err=%v", state, ver, err)
	}
	if stub.readCalls != 1 || stub.readSnapState[0] != "task-v1" {
		t.Fatalf("cold readCalls=%d snapStates=%v, want 1 [task-v1]", stub.readCalls, stub.readSnapState)
	}

	// Corrupt snapshot falls back cleanly to full event fold.
	stub.corruptSnap = true
	stub.readCalls = 0
	stub.readSnapState = nil
	state, ver, err = cs.StateAt(ctx, "t1", 0)
	if err != nil || ver != 3 || state.Title != "v3" {
		t.Fatalf("corrupt fallback StateAt = %+v ver=%d err=%v", state, ver, err)
	}
	if stub.readCalls != 2 || stub.readSnapState[0] != "task-v1" || stub.readSnapState[1] != "" {
		t.Fatalf("corrupt fallback readCalls=%d snapStates=%v, want 2 [task-v1 \"\"]", stub.readCalls, stub.readSnapState)
	}
}

func TestRemoteObserverRetriesTransientRenewAndCancelsAtDeadline(t *testing.T) {
	t.Run("recovers after transient failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stub := &stubRenewCluster{Cell: urdrtest.NewCluster(),
				records:        []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "transient")},
				failRenewCount: 2, // first 2 attempts fail (t=4s, t=4.5s), 3rd succeeds (t=5s) well before 9s deadline
			}
			app := urdr.New(stub)
			stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			r := urdr.NewReactor(app, "retry-sub")
			urdr.ObserveBatch(r, stream, func(ctx context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
				select {
				case <-time.After(11 * time.Second):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); app.Run(ctx) }()

			time.Sleep(12 * time.Second)
			synctest.Wait()
			cancel()
			<-done

			if stub.renews.Load() < 3 {
				t.Fatalf("RenewGrant attempts = %d, want >= 3", stub.renews.Load())
			}
			if stub.acks.Load() != 1 {
				t.Fatalf("Ack count = %d, want 1", stub.acks.Load())
			}
		})
	})

	t.Run("cancels at grant deadline when renewals keep failing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stub := &stubRenewCluster{Cell: urdrtest.NewCluster(),
				records:        []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "expired")},
				failRenewCount: -1,
			}
			app := urdr.New(stub)
			stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			r := urdr.NewReactor(app, "deadline-sub")
			var canceledAt atomic.Int64
			start := time.Now()
			urdr.ObserveBatch(r, stream, func(ctx context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
				<-ctx.Done()
				canceledAt.CompareAndSwap(0, int64(time.Since(start)))
				return ctx.Err()
			})

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); app.Run(ctx) }()

			time.Sleep(9500 * time.Millisecond)
			synctest.Wait()
			cancel()
			<-done

			got := time.Duration(canceledAt.Load())
			if got == 0 || got > 9200*time.Millisecond {
				t.Fatalf("handler canceled at %v, want <= 9.2s", got)
			}
			if stub.acks.Load() != 0 {
				t.Fatalf("Ack count = %d, want 0", stub.acks.Load())
			}
		})
	})
}

func TestRemoteObserverStopsAtMaxGrantDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stub := &stubRenewCluster{Cell: urdrtest.NewCluster(),
			records: []*v1.ClusterRecord{mustTaskRecord(t, stubPosition(1), 1, "hung")},
		}
		app := urdr.New(stub)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		r := urdr.NewReactor(app, "hung-sub")
		var canceled atomic.Bool
		urdr.ObserveBatch(r, stream, func(ctx context.Context, _ []urdr.Delivery[*task.TaskEvent]) error {
			<-ctx.Done()
			canceled.Store(true)
			return ctx.Err()
		})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.Run(ctx) }()

		time.Sleep(5*time.Minute + time.Second)
		synctest.Wait()
		cancel()
		<-done

		if !canceled.Load() {
			t.Fatal("hung handler was not canceled at max grant duration")
		}
		if stub.acks.Load() != 0 {
			t.Fatalf("Ack count = %d, want 0", stub.acks.Load())
		}
	})
}

func TestSnapshotEveryPanicsOnInvalidStateVersion(t *testing.T) {
	for _, bad := range []string{"", strings.Repeat("a", 513), string([]byte{0xff})} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("SnapshotEvery(10, %q) did not panic", bad)
				}
			}()
			app := urdr.New(unavailableCluster{Cell: urdrtest.NewCluster()})
			s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			s.SnapshotEvery(10, bad)
		}()
	}
}

type flakyReplayCluster struct {
	urdr.Cell
	records         []*v1.ClusterRecord
	captureAttempts atomic.Int32
	readAttempts    atomic.Int32
}

func (*flakyReplayCluster) Check(context.Context) error { return nil }

func (*flakyReplayCluster) PositionInfo() *v1.PositionInfo {
	return logposition.New("src1", 1, logposition.Started("e")).PositionInfo()
}

func (f *flakyReplayCluster) CaptureReplay(_ context.Context, _ *v1.CaptureReplayRequest) (*v1.CaptureReplayResponse, error) {
	if f.captureAttempts.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "transient capture error")
	}
	return v1.CaptureReplayResponse_builder{
		Cuts: []*v1.ReplayCut{
			v1.ReplayCut_builder{Source: "src1", Shard: 0, EndPosition: f.records[len(f.records)-1].GetPosition()}.Build(),
		},
	}.Build(), nil
}

func (f *flakyReplayCluster) ReadReplay(_ context.Context, req *v1.ReadReplayRequest) (*v1.ReadReplayResponse, error) {
	attempt := f.readAttempts.Add(1)
	if attempt == 2 {
		// Fail first attempt at page 2; client must retry from after without re-reading page 1.
		return nil, connect.NewError(connect.CodeUnavailable, "transient page error")
	}
	start := 0
	if req.GetAfterPosition() != "" {
		for i, rec := range f.records {
			if rec.GetPosition() == req.GetAfterPosition() {
				start = i + 1
				break
			}
		}
	}
	if start >= len(f.records) {
		return v1.ReadReplayResponse_builder{NextPosition: req.GetEndPosition(), Done: true}.Build(), nil
	}
	rec := f.records[start]
	done := start+1 >= len(f.records)
	return v1.ReadReplayResponse_builder{
		Records:      []*v1.ClusterRecord{rec},
		NextPosition: rec.GetPosition(),
		Done:         done,
	}.Build(), nil
}

func TestRemoteReplayRetriesTransientUnavailable(t *testing.T) {
	stub := &flakyReplayCluster{
		Cell: urdrtest.NewCluster(),
		records: []*v1.ClusterRecord{
			mustTaskRecord(t, stubPosition(1), 1, "first"),
			mustTaskRecord(t, stubPosition(2), 2, "second"),
		},
	}
	app := urdr.New(stub)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	var got []string
	if err := stream.Replay(t.Context(), func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		got = append(got, d.Position)
		return nil
	}); err != nil {
		t.Fatalf("Replay = %v", err)
	}
	if len(got) != 2 || got[0] != stub.records[0].GetPosition() || got[1] != stub.records[1].GetPosition() {
		t.Fatalf("replayed positions = %v, want 2 distinct records", got)
	}
	if stub.captureAttempts.Load() != 2 || stub.readAttempts.Load() != 3 {
		t.Fatalf("attempts capture=%d read=%d, want 2, 3", stub.captureAttempts.Load(), stub.readAttempts.Load())
	}
}

type rejectionCluster struct {
	stubHistoryReplayCluster
	rejection []byte
}

func (s *rejectionCluster) LookupDecision(context.Context, *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	res := v1.LookupDecisionResponse_builder{}.Build()
	if s.rejection != nil {
		res.SetOutcome(v1.CommitDecisionResponse_builder{Replayed: true, Rejection: s.rejection}.Build())
	}
	return res, nil
}

func (s *rejectionCluster) CommitDecision(_ context.Context, req *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	s.rejection = req.GetRejection()
	return v1.CommitDecisionResponse_builder{Rejection: s.rejection}.Build(), nil
}

func TestRemoteRecordedRejection(t *testing.T) {
	t.Parallel()
	stub := &rejectionCluster{stubHistoryReplayCluster: stubHistoryReplayCluster{Cell: urdrtest.NewCluster()}}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(stub), "task")
	rejection := connect.NewError(connect.CodeInvalidArgument, "bad").
		WithDetail(&connect.ErrorDetail{Type: "A", Value: []byte{8, 1}}).
		WithDetail(&connect.ErrorDetail{Type: "B", Value: []byte{8, 2}})
	calls := 0
	cmd := urdr.NewCommand(stream, (*task.CreateTaskRequest).GetTaskId, func(tasks.Task, context.Context, *task.CreateTaskRequest) ([]*task.TaskEvent, error) {
		calls++
		return nil, rejection
	}, urdr.WithCommandID((*task.CreateTaskRequest).GetCommandId, (*task.CreateTaskRequest).SetCommandId), urdr.WithTargetRules[*task.CreateTaskRequest]("test"))
	req := task.CreateTaskRequest_builder{TaskId: "1", CommandId: "key", Title: "first"}.Build()
	var zero urdr.Result[tasks.Task]
	for i := range 2 {
		res, err := cmd.Execute(t.Context(), req)
		var got *connect.Error
		if !reflect.DeepEqual(res, zero) || !errors.As(err, &got) || got.Code() != rejection.Code() || got.Message() != rejection.Message() {
			t.Fatalf("attempt %d = %+v, %v", i, res, err)
		}
		// The recorded details, and the Decision for a client.
		if details := got.Details(); len(details) != 3 || !reflect.DeepEqual(details[:2], rejection.Details()) || details[2].Type != "urdr.v1.Decision" {
			t.Fatalf("attempt %d has the details %v", i, details)
		}
		if d, ok := urdr.DecisionOf(err); !ok || d.GetCommandId() != "key" || d.GetOutcome() != v1.Decision_OUTCOME_REJECTED {
			t.Fatalf("attempt %d = %+v, %v", i, res, err)
		}
	}
	if calls != 1 {
		t.Fatalf("decisions = %d, want 1", calls)
	}
	// A stored google.rpc.Status with two unregistered detail types.
	const wire = "\x08\x03\x12\x03bad" +
		"\x1a\x1b\x0a\x15type.googleapis.com/A\x12\x02\x08\x01" +
		"\x1a\x1b\x0a\x15type.googleapis.com/B\x12\x02\x08\x02"
	if string(stub.rejection) != wire {
		t.Fatalf("committed rejection = %q", stub.rejection)
	}
	stub.rejection = []byte{0xff}
	res, err := cmd.Execute(t.Context(), req)
	var wrapped *connect.Error
	if !reflect.DeepEqual(res, zero) || !errors.Is(err, proto.Error) || errors.As(err, &wrapped) {
		t.Fatalf("corrupt replay = %+v, %v", res, err)
	}
}

type retrySnapshotCluster struct {
	stubSnapshotCluster
	lookups []*v1.LookupDecisionRequest
	commits []*v1.CommitDecisionRequest
}

func (s *retrySnapshotCluster) LookupDecision(_ context.Context, req *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	s.lookups = append(s.lookups, proto.CloneOf(req))
	return v1.LookupDecisionResponse_builder{
		History: v1.ReadHistoryResponse_builder{ThroughVersion: uint64(len(s.records))}.Build(),
	}.Build(), nil
}

func (s *retrySnapshotCluster) CommitDecision(ctx context.Context, req *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	s.commits = append(s.commits, proto.CloneOf(req))
	if len(s.commits) == 1 {
		return nil, connect.NewError(connect.CodeAborted, "retry")
	}
	return s.stubSnapshotCluster.CommitDecision(ctx, req)
}

func TestRemoteRetryUsesCommittedPrefix(t *testing.T) {
	t.Parallel()
	stub := &retrySnapshotCluster{stubSnapshotCluster: stubSnapshotCluster{Cell: urdrtest.NewCluster()}}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(stub), "task")
	stream.SnapshotEvery(2, "task-v1")
	create := urdr.NewCommand(stream, (*task.CreateTaskRequest).GetTaskId, tasks.Task.Create,
		urdr.WithCommandID((*task.CreateTaskRequest).GetCommandId, (*task.CreateTaskRequest).SetCommandId), urdr.WithTargetRules[*task.CreateTaskRequest]("test"))
	rename := urdr.NewCommand(stream, (*task.RenameTaskRequest).GetTaskId, tasks.Task.Rename,
		urdr.WithCommandID((*task.RenameTaskRequest).GetCommandId, (*task.RenameTaskRequest).SetCommandId), urdr.WithTargetRules[*task.RenameTaskRequest]("test"))
	if _, err := create.Execute(t.Context(), task.CreateTaskRequest_builder{TaskId: "1", CommandId: "create", Title: "first"}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, title := range []string{"second", "third"} {
		if _, err := rename.Execute(t.Context(), task.RenameTaskRequest_builder{TaskId: "1", CommandId: title, Title: title}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if len(stub.lookups) != 4 || len(stub.commits) != 4 || stub.readCalls != 0 {
		t.Fatalf("lookups = %d, commits = %d, separate reads = %d", len(stub.lookups), len(stub.commits), stub.readCalls)
	}
	if !proto.Equal(stub.lookups[0], stub.lookups[1]) || !proto.Equal(stub.commits[0], stub.commits[1]) {
		t.Fatal("retry changed the lookup or commit request")
	}
	for i, version := range []uint64{0, 0, 1, 2} {
		req := stub.lookups[i]
		wantSnapshot := ""
		if version == 0 {
			wantSnapshot = "task-v1"
		}
		if !req.HasHistoryAfterVersion() || req.GetHistoryAfterVersion() != version || req.GetSnapshotStateVersion() != wantSnapshot {
			t.Fatalf("lookup %d = %v", i, req)
		}
		if commit := stub.commits[i]; commit.GetExpectedVersion() != version || commit.HasSnapshot() != (version == 1) {
			t.Fatalf("commit %d = %v", i, commit)
		}
	}
}
