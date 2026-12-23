// Package adminsvc implements urdr.v1.AdminService on a store, once for
// both of the ways it is served: by an application's admin server
// (urdr.AdminServer), which knows the application's types, and by a
// console reading the database alone. What differs between them comes in
// through App.
package adminsvc

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// RecordEvery is how often a running process records again what its App
// registered, and ForgetAfter how far behind the latest recording a
// stream type, reactor falls before a console reading the
// database alone takes it as gone: no process runs it any more.
const (
	RecordEvery = 10 * time.Minute
	ForgetAfter = time.Hour
)

// Reader provides application data and operator controls.
type Reader interface {
	// Application is what the application registered.
	Application(ctx context.Context) (*urdrv1.Application, error)
	// Events returns what reads the events, as the application is now.
	Events(ctx context.Context) (Events, error)
	// Pause makes the reactor begin no more reactions until ResumeReactor
	// makes it go on, as urdr.Reactor's Pause and Resume do.
	Pause(ctx context.Context, reactor string) error
	ResumeReactor(ctx context.Context, reactor string) error
	// SetHandlerVersion hands the reactor to the processes registering the
	// version.
	SetHandlerVersion(ctx context.Context, reactor string, version uint64) error
	// Actor is who calls, for the requests they make.
	Actor(ctx context.Context) string
	// State is a stream's state at the version (the latest when 0) in JSON,
	// the state before that version's event (the initial state for version
	// 1), and the version it is at.
	State(ctx context.Context, streamType, id string, version uint64) (json, previous string, at uint64, err error)
}

// Events reads an application's stored events and scheduled commands.
type Events interface {
	// Readable reports whether the stream type's events can be read.
	Readable(streamType string) bool
	// Event returns a stored event of a readable stream type as
	// AdminService returns it.
	Event(r store.Record) (*urdrv1.AdminEvent, error)
	// Command returns a scheduled command's data, a message of the type
	// named, in proto3 JSON, or nothing when it cannot decode it.
	Command(name string, data []byte) string
}

// Service implements urdrv1connect.AdminServiceHandler.
type Service struct {
	app  CellApp
	cell CellReader
	// stopped ends the watches when Stop is called.
	stopped context.Context
	stop    context.CancelFunc
}

var _ urdrv1connect.AdminServiceHandler = (*Service)(nil)

// Stop ends the watches (WatchEvents) running and those started later, as
// a server shutting down does: an http.Server's Shutdown waits for them
// otherwise, since it does not end the requests' contexts.
func (s *Service) Stop() {
	s.stop()
}

// GetApplication implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetApplication(ctx context.Context, _ *urdrv1.GetApplicationRequest) (*urdrv1.GetApplicationResponse, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	return urdrv1.GetApplicationResponse_builder{Application: app}.Build(), nil
}

// GetStatus implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetStatus(ctx context.Context, _ *urdrv1.GetStatusRequest) (*urdrv1.GetStatusResponse, error) {
	return s.app.CellStatus(ctx)
}

// ActivityLimit is how many of the latest events GetActivity counts at
// most, so that it reads a bounded part of the events.
const ActivityLimit = 100_000

// GetActivity implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetActivity(ctx context.Context, req *urdrv1.GetActivityRequest) (*urdrv1.GetActivityResponse, error) {
	window := time.Hour
	if req.HasWindow() {
		window = req.GetWindow().AsDuration()
	}
	if window < time.Minute || window > 7*24*time.Hour {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "window %s: want at least a minute and at most a week", window)
	}
	bucket := window / 60
	if req.HasBucket() {
		bucket = req.GetBucket().AsDuration()
	}
	bucket = min(max(bucket, time.Minute, window/1000), window)
	// The buckets end now, whole from start.
	n := (window + bucket - 1) / bucket
	start := time.Now().Add(-n * bucket).Truncate(time.Second)
	a, err := s.activity(ctx, start, bucket)
	if err != nil {
		return nil, err
	}
	counts := make([]*urdrv1.ActivityCount, 0, len(a.Counts))
	for _, c := range a.Counts {
		// An event stored at the moment the call began falls past the last
		// bucket.
		b := min(uint32(c.Bucket), uint32(n-1))
		counts = append(counts, urdrv1.ActivityCount_builder{
			Bucket: b, StreamType: c.StreamType, Event: c.Event, Count: uint32(c.Count),
		}.Build())
	}
	return urdrv1.GetActivityResponse_builder{
		TotalEvents: a.TotalEvents,
		Start:       timestamppb.New(start),
		Bucket:      durationpb.New(bucket),
		Buckets:     uint32(n),
		Counts:      counts,
		Partial:     a.Partial,
	}.Build(), nil
}

func progressMessages(ps []Progress) []*urdrv1.Progress {
	out := make([]*urdrv1.Progress, len(ps))
	for i, p := range ps {
		f := p.Failure
		b := urdrv1.Progress_builder{
			Name:           p.Name,
			TotalEvents:    p.TotalEvents,
			Behind:         p.Behind,
			Lag:            durationpb.New(p.Lag),
			Skipped:        uint32(p.Skipped),
			Parked:         uint32(p.Parked),
			Error:          f.Error,
			Stopped:        f.Stopped,
			Failing:        p.Failing,
			Paused:         p.Paused,
			HandlerVersion: p.HandlerVersion,
		}
		if f.Name != "" {
			b.Since, b.UpdatedAt = timestamppb.New(f.Since), timestamppb.New(f.UpdatedAt)
		}
		out[i] = b.Build()
	}
	return out
}

func (s *Service) SkipFailedEvent(ctx context.Context, req *urdrv1.SkipFailedEventRequest) (*urdrv1.SkipFailedEventResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	_, err := s.cell.SkipFailure(ctx, urdrv1.SkipFailureRequest_builder{Subscriber: req.GetName(), Position: req.GetPosition(), Actor: s.app.Actor(ctx)}.Build())
	return &urdrv1.SkipFailedEventResponse{}, err
}

// PauseReactor implements urdrv1connect.AdminServiceHandler.
func (s *Service) PauseReactor(ctx context.Context, req *urdrv1.PauseReactorRequest) (*urdrv1.PauseReactorResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.PauseReactorResponse{}, s.app.Pause(ctx, req.GetName())
}

// ResumeReactor implements urdrv1connect.AdminServiceHandler.
func (s *Service) ResumeReactor(ctx context.Context, req *urdrv1.ResumeReactorRequest) (*urdrv1.ResumeReactorResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.ResumeReactorResponse{}, s.app.ResumeReactor(ctx, req.GetName())
}

// SetReactorHandlerVersion implements urdrv1connect.AdminServiceHandler.
func (s *Service) SetReactorHandlerVersion(ctx context.Context, req *urdrv1.SetReactorHandlerVersionRequest) (*urdrv1.SetReactorHandlerVersionResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.SetReactorHandlerVersionResponse{}, s.app.SetHandlerVersion(ctx, req.GetName(), req.GetHandlerVersion())
}

// ListSkippedEvents implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListSkippedEvents(ctx context.Context, req *urdrv1.ListSkippedEventsRequest) (*urdrv1.ListSkippedEventsResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	var out urdrv1.ListSkippedEventsResponse_builder
	after := ""
	for {
		page, err := s.cell.ListSkipped(ctx, urdrv1.ListSkippedRequest_builder{Subscriber: req.GetName(), After: after}.Build())
		if err != nil {
			return nil, err
		}
		for _, sk := range page.GetEvents() {
			out.Events = append(out.Events, urdrv1.SkippedEvent_builder{Position: sk.GetPosition(), Error: sk.GetError(), RecordedAt: timestamppb.New(time.UnixMicro(sk.GetRecordedMicros()))}.Build())
		}
		if after = page.GetNext(); after == "" {
			return out.Build(), nil
		}
	}
}

// ListParkedStreams implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListParkedStreams(ctx context.Context, req *urdrv1.ListParkedStreamsRequest) (*urdrv1.ListParkedStreamsResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	var out urdrv1.ListParkedStreamsResponse_builder
	after := ""
	for {
		page, err := s.cell.ListParked(ctx, urdrv1.ListParkedRequest_builder{Subscriber: req.GetName(), After: after}.Build())
		if err != nil {
			return nil, err
		}
		for _, f := range page.GetStreams() {
			p := urdrv1.ParkedStream_builder{StreamType: f.GetStreamType(), StreamId: f.GetStreamId(), Version: f.GetVersion(), Position: f.GetPosition(), Error: f.GetError(), Failures: f.GetFailures()}
			if n := f.GetSinceMicros(); n != 0 {
				p.Since = timestamppb.New(time.UnixMicro(n))
			}
			if n := f.GetRetryMicros(); n != 0 {
				p.RetryAt = timestamppb.New(time.UnixMicro(n))
			}
			out.Streams = append(out.Streams, p.Build())
		}
		if after = page.GetNext(); after == "" {
			return out.Build(), nil
		}
	}
}

// RetrySkippedEvent implements urdrv1connect.AdminServiceHandler.
func (s *Service) RetrySkippedEvent(ctx context.Context, req *urdrv1.RetrySkippedEventRequest) (*urdrv1.RetrySkippedEventResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	id, err := cellstate.EnqueueRetry(ctx, s.cell, req.GetName(), req.GetPosition(), s.app.Actor(ctx))
	if err != nil {
		return nil, err
	}
	return urdrv1.RetrySkippedEventResponse_builder{RequestId: id}.Build(), nil
}

// reactor checks that the application has the reactor.
func (s *Service) reactor(ctx context.Context, name string) error {
	app, err := s.app.Application(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(app.GetReactors(), func(r *urdrv1.Reactor) bool { return r.GetName() == name }) {
		return connect.Errorf(connect.CodeNotFound, "no reactor is named %q", name)
	}
	return nil
}

// defaultRequests is how many requests ListRequests lists without a limit.
const defaultRequests = 100

// ListRequests implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListRequests(ctx context.Context, req *urdrv1.ListRequestsRequest) (*urdrv1.ListRequestsResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultRequests
	}
	filter := store.RequestFilter{Name: req.GetName(), Before: req.GetBefore(), Limit: limit, Open: req.GetOpen()}

	ops, err := cellstate.Requests(ctx, s.cell, filter)
	if err != nil {
		return nil, err
	}
	var out urdrv1.ListRequestsResponse_builder
	for _, op := range ops {
		out.Requests = append(out.Requests, operationMessage(op))
	}
	return out.Build(), nil
}

// GetRequest implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetRequest(ctx context.Context, req *urdrv1.GetRequestRequest) (*urdrv1.GetRequestResponse, error) {
	op, _, err := cellstate.Request(ctx, s.cell, req.GetId())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetRequestResponse_builder{Request: operationMessage(op)}.Build(), nil
}

// CancelRequest implements urdrv1connect.AdminServiceHandler.
func (s *Service) CancelRequest(ctx context.Context, req *urdrv1.CancelRequestRequest) (*urdrv1.CancelRequestResponse, error) {
	return &urdrv1.CancelRequestResponse{}, cellstate.CancelRequest(ctx, s.cell, req.GetId())
}

// defaultSchedules is how many scheduled commands ListScheduledCommands
// lists without a limit.
const defaultSchedules = 100

// ListScheduledCommands implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListScheduledCommands(ctx context.Context, req *urdrv1.ListScheduledCommandsRequest) (*urdrv1.ListScheduledCommandsResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultSchedules
	}
	f := store.ScheduleFilter{Command: req.GetCommand(), Reactor: req.GetReactor(), Limit: limit}
	if req.GetAfterKey() != "" {
		if !req.HasAfterNextAt() {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "after_key needs after_next_at")
		}
		f.After = store.Scheduled{Key: req.GetAfterKey(), Next: req.GetAfterNextAt().AsTime()}
	}
	var scheduled []store.Scheduled
	var err error

	scheduled, err = cellstate.Schedules(ctx, s.cell, f)

	if err != nil {
		return nil, engine.Failure(err)
	}
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*urdrv1.ScheduledCommand, len(scheduled))
	for i, sc := range scheduled {
		reactor, _, timerID, _ := store.ParseTimer(sc.Timer)
		out[i] = urdrv1.ScheduledCommand_builder{
			Key:           sc.Key,
			Reactor:       reactor,
			TimerId:       timerID,
			Command:       sc.Command,
			Json:          reader.Command(sc.Command, sc.Data),
			Size:          uint32(len(sc.Data)),
			DueAt:         timestamppb.New(sc.Due),
			NextAt:        timestamppb.New(sc.Next),
			Attempts:      uint32(sc.Attempts),
			CausedBy:      sc.Origin.CausedBy,
			CorrelationId: sc.Origin.CorrelationID,
			Actor:         sc.Origin.Actor,
		}.Build()
	}
	return urdrv1.ListScheduledCommandsResponse_builder{Commands: out}.Build(), nil
}

// CancelScheduledCommand implements urdrv1connect.AdminServiceHandler.
func (s *Service) CancelScheduledCommand(ctx context.Context, req *urdrv1.CancelScheduledCommandRequest) (*urdrv1.CancelScheduledCommandResponse, error) {
	if req.GetKey() == "" {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "a scheduled command's key is not empty")
	}
	err := cellstate.CancelScheduled(ctx, s.cell, req.GetKey(), s.app.Actor(ctx))

	switch {
	case errors.Is(err, store.ErrNotScheduled):
		return nil, connect.Errorf(connect.CodeNotFound, "no command is scheduled with the key %q", req.GetKey())
	case err != nil:
		return nil, engine.Failure(err)
	}
	return &urdrv1.CancelScheduledCommandResponse{}, nil
}

var (
	requestKinds = map[store.RequestKind]urdrv1.RequestKind{
		store.RequestRebuild:        urdrv1.RequestKind_REQUEST_KIND_REBUILD,
		store.RequestRetry:          urdrv1.RequestKind_REQUEST_KIND_RETRY,
		store.RequestResume:         urdrv1.RequestKind_REQUEST_KIND_RESUME,
		store.RequestSkipFailed:     urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED,
		store.RequestUnschedule:     urdrv1.RequestKind_REQUEST_KIND_UNSCHEDULE,
		store.RequestPause:          urdrv1.RequestKind_REQUEST_KIND_PAUSE,
		store.RequestHandlerVersion: urdrv1.RequestKind_REQUEST_KIND_HANDLER_VERSION,
	}
	requestStates = map[store.RequestState]urdrv1.RequestState{
		store.RequestPending:   urdrv1.RequestState_REQUEST_STATE_PENDING,
		store.RequestRunning:   urdrv1.RequestState_REQUEST_STATE_RUNNING,
		store.RequestSucceeded: urdrv1.RequestState_REQUEST_STATE_SUCCEEDED,
		store.RequestFailed:    urdrv1.RequestState_REQUEST_STATE_FAILED,
		store.RequestCanceled:  urdrv1.RequestState_REQUEST_STATE_CANCELED,
		store.RequestExpired:   urdrv1.RequestState_REQUEST_STATE_EXPIRED,
	}
)

func operationMessage(op cellstate.Operation) *urdrv1.Request {
	m := requestMessage("", op.Request)
	m.SetPosition(op.Position)
	return m
}

func requestMessage(source string, r store.Request) *urdrv1.Request {
	b := urdrv1.Request_builder{
		Id:             r.ID,
		Kind:           requestKinds[r.Kind],
		Name:           r.Name,
		Position:       store.ScopePosition(source, r.Key.String()),
		Actor:          r.Actor,
		State:          requestStates[r.State],
		Error:          r.Error,
		RequestedAt:    timestamppb.New(r.RequestedAt),
		HandlerVersion: r.HandlerVersion,
	}
	if !r.FinishedAt.IsZero() {
		b.FinishedAt = timestamppb.New(r.FinishedAt)
	}
	return b.Build()
}

// defaultPage limits stream listings and history reads when the caller omits a limit.
const defaultPage = 100

// ListStreams implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListStreams(ctx context.Context, req *urdrv1.ListStreamsRequest) (*urdrv1.ListStreamsResponse, error) {
	if _, err := s.eventReader(ctx, req.GetStreamType()); err != nil {
		return nil, err
	}

	out, err := s.cell.ListStreams(ctx, urdrv1.Inspection_ListStreamsRequest_builder{StreamType: req.GetStreamType(), AfterId: req.GetAfterId(), IdPrefix: req.GetIdPrefix(), Limit: req.GetLimit()}.Build())
	if err != nil {
		return nil, err
	}
	return urdrv1.ListStreamsResponse_builder{Streams: out.GetStreams(), NextId: out.GetNextId()}.Build(), nil
}

// ReadStream implements urdrv1connect.AdminServiceHandler.
func (s *Service) ReadStream(ctx context.Context, req *urdrv1.ReadStreamRequest) (*urdrv1.ReadStreamResponse, error) {
	reader, err := s.eventReader(ctx, req.GetStreamType())
	if err != nil {
		return nil, err
	}
	limit := cmp.Or(int(req.GetLimit()), defaultPage)

	return s.readCellStream(ctx, reader, req, limit)
}

// GetEvent implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetEvent(ctx context.Context, req *urdrv1.GetEventRequest) (*urdrv1.GetEventResponse, error) {
	return s.readCellEvent(ctx, req)
}

// GetStreamState implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetStreamState(ctx context.Context, req *urdrv1.GetStreamStateRequest) (*urdrv1.GetStreamStateResponse, error) {
	if req.GetStreamId() == "" {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "no stream id")
	}
	json, previous, at, err := s.app.State(ctx, req.GetStreamType(), req.GetStreamId(), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetStreamStateResponse_builder{Json: json, PreviousJson: previous, Version: at}.Build(), nil
}

// maxLatest is how many of the latest events WatchEvents looks at first at
// most, checkpointEvery how many events it leaves out in a row before it
// sends a checkpoint, and quietEvery how long it goes without sending
// before it sends one.
const (
	maxLatest       = 1000
	checkpointEvery = 100
)

var quietEvery = 30 * time.Second

// WatchEvents implements urdrv1connect.AdminServiceHandler.
func (s *Service) WatchEvents(ctx context.Context, req *urdrv1.WatchEventsRequest, stream urdrv1connect.AdminServiceWatchEventsServerStream) error {
	if s.stopped.Err() != nil {
		return connect.Errorf(connect.CodeUnavailable, "the server is stopping")
	}
	if req.GetLatest() > maxLatest {
		return connect.Errorf(connect.CodeInvalidArgument, "latest is %d, more than %d", req.GetLatest(), maxLatest)
	}
	types := req.GetStreamTypes()
	reader, err := s.eventReader(ctx, types...)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.stopped, cancel)()

	var mu sync.Mutex
	var passed string
	var left int
	sentAt := time.Now()
	checkpoint := func(cur string) error {
		left, sentAt = 0, time.Now()
		return stream.Send(urdrv1.WatchEventsResponse_builder{Cursor: cur}.Build())
	}
	readAt := time.Now()
	send := func(r store.Record, cur string) error {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(readAt) > time.Minute {
			if reader, err = s.eventReader(ctx, types...); err != nil {
				return err
			}
			readAt = time.Now()
		}
		if (len(types) == 0 || slices.Contains(types, r.Stream.Type)) && reader.Readable(r.Stream.Type) {
			e, err := s.readEvent(ctx, reader, r)
			if err != nil {
				return engine.Failure(err)
			}
			left, sentAt = 0, time.Now()
			if err := stream.Send(urdrv1.WatchEventsResponse_builder{Event: e, Cursor: cur}.Build()); err != nil {
				return err
			}
			passed = cur
			return nil
		}
		passed = cur
		if left++; left == checkpointEvery {
			return checkpoint(cur)
		}
		return nil
	}

	latest, startCursor, follow, err := s.openWatch(ctx, req)
	if err != nil {
		return err
	}
	for _, r := range latest {
		if err := send(r, startCursor); err != nil {
			return err
		}
	}
	passed = startCursor
	if err := checkpoint(startCursor); err != nil {
		return err
	}

	every := quietEvery
	quieted := make(chan struct{})
	defer func() {
		cancel()
		<-quieted
	}()
	go func() {
		defer close(quieted)
		t := time.NewTicker(every / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			mu.Lock()
			var err error
			if time.Since(sentAt) >= every {
				err = checkpoint(passed)
			}
			mu.Unlock()
			if err != nil {
				cancel()
				return
			}
		}
	}()
	err = follow(ctx, send)
	var ce *connect.Error
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.NewError(connect.CodeInvalidArgument, "cursor is ahead of the event store")
	case ctx.Err() != nil:
		return nil
	case errors.As(err, &ce):
		return err
	default:
		return engine.Failure(err)
	}
}

// eventReader checks every requested stream type before reading any events.
func (s *Service) eventReader(ctx context.Context, types ...string) (Events, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	for _, typ := range types {
		if !reader.Readable(typ) {
			return nil, notReadable(typ)
		}
	}
	return reader, nil
}

func notReadable(streamType string) error {
	return connect.Errorf(connect.CodeNotFound, "no stream type %q can be read", streamType)
}

// Status summarizes reactors, and schedules.
type Status struct {
	Reactors []Progress
	Overdue  int
}

// Progress summarizes one reactor across all shards.
type Progress struct {
	Source         string
	Name           string
	TotalEvents    uint64
	Behind         uint64
	Lag            time.Duration
	Skipped        int
	Parked         int
	Failure        store.Failure
	Failing        string
	Paused         bool
	HandlerVersion uint64
}

func (s *Service) readEvent(ctx context.Context, reader Events, r store.Record) (*urdrv1.AdminEvent, error) {
	return reader.Event(r)
}
