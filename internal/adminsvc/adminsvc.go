// Package adminsvc implements urdr.v1.AdminService on a store, once for
// both of the ways it is served: by an application's admin server
// (urdr.AdminServer), which knows the application's types, and by a
// console reading the database alone. What differs between them comes in
// through App.
package adminsvc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// RecordEvery is how often a running process records again what its App
// registered, and ForgetAfter how far behind the latest recording a
// stream type, projection or reactor falls before a console reading the
// database alone takes it as gone: no process runs it any more.
const (
	RecordEvery = 10 * time.Minute
	ForgetAfter = time.Hour
)

// App is the application a Service operates.
type App interface {
	// Application is what the application registered.
	Application(ctx context.Context) (*urdrv1.Application, error)
	// Events returns what reads the events, as the application is now.
	Events(ctx context.Context) (Events, error)
	// Resume restarts the background projection after it stopped on an
	// event, and SkipFailed gives up on the event it fails on (at the
	// position, or any when it is 0), as urdr.Background's do.
	Resume(ctx context.Context, projection string) error
	SkipFailed(ctx context.Context, projection string, position uint64) error
	// Pause makes the reactor begin no more reactions until ResumeReactor
	// makes it go on, as urdr.Reactor's Pause and Resume do.
	Pause(ctx context.Context, reactor string) error
	ResumeReactor(ctx context.Context, reactor string) error
	// Actor is who calls, for the requests they make.
	Actor(ctx context.Context) string
	// State is a stream's state at the version (the latest when 0) in JSON,
	// the state before that version's event (the initial state for version
	// 1), and the version it is at.
	State(ctx context.Context, streamType, id string, version uint64) (json, previous string, at uint64, err error)
	// Tail sends every event after the position, then each new one, until
	// ctx ends or send fails (ErrUnknownPosition when no event has the
	// position), as engine.Engine.Tail does.
	Tail(ctx context.Context, after uint64, send func(store.Record) error) error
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
	store store.Store
	app   App
	// stopped ends the watches when Stop is called.
	stopped context.Context
	stop    context.CancelFunc
}

var _ urdrv1connect.AdminServiceHandler = (*Service)(nil)

// New returns a Service operating the application on the store.
func New(s store.Store, app App) *Service {
	stopped, stop := context.WithCancel(context.Background())
	return &Service{store: s, app: app, stopped: stopped, stop: stop}
}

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
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	var projections []string
	for _, p := range app.GetProjections() {
		if p.GetBackground() {
			projections = append(projections, p.GetName())
		}
	}
	var reactors []Follower
	for _, r := range app.GetReactors() {
		reactors = append(reactors, Follower{Name: r.GetName(), Partitions: int(r.GetPartitions())})
	}
	st, err := ReadStatus(ctx, s.store, projections, reactors)
	if err != nil {
		return nil, err
	}
	return urdrv1.GetStatusResponse_builder{
		Projections: progressMessages(st.Projections),
		Reactors:    progressMessages(st.Reactors),
		Overdue:     uint32(st.Overdue),
	}.Build(), nil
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
	a, err := s.store.Activity(ctx, start, bucket, ActivityLimit)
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
		Head:    a.Head,
		Start:   timestamppb.New(start),
		Bucket:  durationpb.New(bucket),
		Buckets: uint32(n),
		Counts:  counts,
		Partial: a.Partial,
	}.Build(), nil
}

func progressMessages(ps []Progress) []*urdrv1.Progress {
	out := make([]*urdrv1.Progress, len(ps))
	for i, p := range ps {
		f := p.Failure
		b := urdrv1.Progress_builder{
			Name:     p.Name,
			Position: p.Position,
			Behind:   p.Behind,
			Lag:      durationpb.New(p.Lag),
			Skipped:  uint32(p.Skipped),
			Error:    f.Error,
			Stopped:  f.Stopped,
			Failing:  f.Position,
			Paused:   p.Paused,
		}
		if f.Name != "" {
			b.Since, b.UpdatedAt = timestamppb.New(f.Since), timestamppb.New(f.UpdatedAt)
		}
		out[i] = b.Build()
	}
	return out
}

// RebuildProjection implements urdrv1connect.AdminServiceHandler.
func (s *Service) RebuildProjection(ctx context.Context, req *urdrv1.RebuildProjectionRequest) (*urdrv1.RebuildProjectionResponse, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	name := req.GetName()
	i := slices.IndexFunc(app.GetProjections(), func(p *urdrv1.Projection) bool { return p.GetName() == name })
	if i < 0 {
		return nil, connect.Errorf(connect.CodeNotFound, "no projection is named %q", name)
	}
	if !app.GetProjections()[i].GetRebuildable() {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "projection %s has no WithSchema or WithReset to rebuild with", name)
	}
	id, err := s.request(ctx, store.Request{Kind: store.RequestRebuild, Name: name})
	if err != nil {
		return nil, err
	}
	return urdrv1.RebuildProjectionResponse_builder{RequestId: id}.Build(), nil
}

// ResumeProjection implements urdrv1connect.AdminServiceHandler.
func (s *Service) ResumeProjection(ctx context.Context, req *urdrv1.ResumeProjectionRequest) (*urdrv1.ResumeProjectionResponse, error) {
	if err := s.background(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.ResumeProjectionResponse{}, s.app.Resume(ctx, req.GetName())
}

// SkipFailedEvent implements urdrv1connect.AdminServiceHandler: for a
// background projection through the App, and for a reactor partition on
// the store, which needs none of the application's code.
func (s *Service) SkipFailedEvent(ctx context.Context, req *urdrv1.SkipFailedEventRequest) (*urdrv1.SkipFailedEventResponse, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	name, position := req.GetName(), req.GetPosition()
	for _, r := range app.GetReactors() {
		for i := range max(int(r.GetPartitions()), 1) {
			if engine.PartitionName(r.GetName(), i, max(int(r.GetPartitions()), 1)) != name {
				continue
			}
			err := s.store.SkipReaction(ctx, r.GetName(), name, position, s.app.Actor(ctx))
			switch {
			case errors.Is(err, store.ErrNotFailing) && position != 0:
				return nil, connect.Errorf(connect.CodeFailedPrecondition, "reactor %s does not fail on the event at %d", name, position)
			case errors.Is(err, store.ErrNotFailing):
				return nil, connect.Errorf(connect.CodeFailedPrecondition, "reactor %s does not fail on an event", name)
			case err != nil:
				return nil, engine.Failure(err)
			}
			return &urdrv1.SkipFailedEventResponse{}, nil
		}
	}
	if err := s.background(ctx, name); err != nil {
		if connect.CodeOf(err) != connect.CodeNotFound {
			return nil, err
		}
		return nil, connect.Errorf(connect.CodeNotFound, "no background projection or reactor partition is named %q", name)
	}
	return &urdrv1.SkipFailedEventResponse{}, s.app.SkipFailed(ctx, name, position)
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

// ListSkippedEvents implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListSkippedEvents(ctx context.Context, req *urdrv1.ListSkippedEventsRequest) (*urdrv1.ListSkippedEventsResponse, error) {
	skipped, err := s.skipped(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	events := make([]*urdrv1.SkippedEvent, len(skipped))
	for i, sk := range skipped {
		events[i] = urdrv1.SkippedEvent_builder{Position: sk.Position, Error: sk.Error, RecordedAt: timestamppb.New(sk.RecordedAt)}.Build()
	}
	return urdrv1.ListSkippedEventsResponse_builder{Events: events}.Build(), nil
}

// RetrySkippedEvent implements urdrv1connect.AdminServiceHandler.
func (s *Service) RetrySkippedEvent(ctx context.Context, req *urdrv1.RetrySkippedEventRequest) (*urdrv1.RetrySkippedEventResponse, error) {
	skipped, err := s.skipped(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(skipped, func(sk store.Skipped) bool { return sk.Position == req.GetPosition() }) {
		return nil, connect.Errorf(connect.CodeNotFound, "%s did not skip the event at %d", req.GetName(), req.GetPosition())
	}
	id, err := s.request(ctx, store.Request{Kind: store.RequestRetry, Name: req.GetName(), Position: req.GetPosition()})
	if err != nil {
		return nil, err
	}
	return urdrv1.RetrySkippedEventResponse_builder{RequestId: id}.Build(), nil
}

// background checks that the application has the background projection.
func (s *Service) background(ctx context.Context, name string) error {
	app, err := s.app.Application(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(app.GetProjections(), func(p *urdrv1.Projection) bool { return p.GetBackground() && p.GetName() == name }) {
		return connect.Errorf(connect.CodeNotFound, "no background projection is named %q", name)
	}
	return nil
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

// PauseError is the error of pausing or resuming the named reactor, from
// the store's: FailedPrecondition when it already is paused, or is not.
func PauseError(err error, name string) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrPaused):
		return connect.Errorf(connect.CodeFailedPrecondition, "reactor %s is already paused", name)
	case errors.Is(err, store.ErrNotPaused):
		return connect.Errorf(connect.CodeFailedPrecondition, "reactor %s is not paused", name)
	}
	return engine.Failure(err)
}

// skipped returns what the background projection or reactor gave up on.
func (s *Service) skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(app.GetReactors(), func(r *urdrv1.Reactor) bool { return r.GetName() == name }) {
		if err := s.background(ctx, name); err != nil {
			if connect.CodeOf(err) != connect.CodeNotFound {
				return nil, err
			}
			return nil, connect.Errorf(connect.CodeNotFound, "no background projection or reactor is named %q", name)
		}
	}
	skipped, err := s.store.Skipped(ctx, name)
	if err != nil {
		return nil, engine.Failure(err)
	}
	return skipped, nil
}

// request records a request by the caller.
func (s *Service) request(ctx context.Context, r store.Request) (uint64, error) {
	r.Actor = s.app.Actor(ctx)
	id, err := s.store.Request(ctx, r)
	if err != nil {
		return 0, engine.Failure(err)
	}
	return id, nil
}

// defaultRequests is how many requests ListRequests lists without a limit.
const defaultRequests = 100

// ListRequests implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListRequests(ctx context.Context, req *urdrv1.ListRequestsRequest) (*urdrv1.ListRequestsResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultRequests
	}
	rs, err := s.store.Requests(ctx, store.RequestFilter{Name: req.GetName(), Before: req.GetBefore(), Limit: limit, Open: req.GetOpen()})
	if err != nil {
		return nil, engine.Failure(err)
	}
	out := make([]*urdrv1.Request, len(rs))
	for i, r := range rs {
		out[i] = requestMessage(r)
	}
	return urdrv1.ListRequestsResponse_builder{Requests: out}.Build(), nil
}

// GetRequest implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetRequest(ctx context.Context, req *urdrv1.GetRequestRequest) (*urdrv1.GetRequestResponse, error) {
	r, err := s.requestByID(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetRequestResponse_builder{Request: requestMessage(r)}.Build(), nil
}

// CancelRequest implements urdrv1connect.AdminServiceHandler.
func (s *Service) CancelRequest(ctx context.Context, req *urdrv1.CancelRequestRequest) (*urdrv1.CancelRequestResponse, error) {
	if _, err := s.requestByID(ctx, req.GetId()); err != nil {
		return nil, err
	}
	switch err := s.store.CancelRequest(ctx, req.GetId()); {
	case errors.Is(err, store.ErrNotPending):
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "request %d is not pending", req.GetId())
	case err != nil:
		return nil, engine.Failure(err)
	}
	return &urdrv1.CancelRequestResponse{}, nil
}

func (s *Service) requestByID(ctx context.Context, id uint64) (store.Request, error) {
	if id == 0 {
		return store.Request{}, connect.Errorf(connect.CodeInvalidArgument, "a request's id is not 0")
	}
	rs, err := s.store.Requests(ctx, store.RequestFilter{ID: id})
	if err != nil {
		return store.Request{}, engine.Failure(err)
	}
	if len(rs) == 0 {
		return store.Request{}, connect.Errorf(connect.CodeNotFound, "no request has the id %d", id)
	}
	return rs[0], nil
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
	scheduled, err := s.store.Schedules(ctx, f)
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
	switch err := s.store.CancelScheduled(ctx, req.GetKey(), s.app.Actor(ctx)); {
	case errors.Is(err, store.ErrNotScheduled):
		return nil, connect.Errorf(connect.CodeNotFound, "no command is scheduled with the key %q", req.GetKey())
	case err != nil:
		return nil, engine.Failure(err)
	}
	return &urdrv1.CancelScheduledCommandResponse{}, nil
}

var (
	requestKinds = map[store.RequestKind]urdrv1.RequestKind{
		store.RequestRebuild:    urdrv1.RequestKind_REQUEST_KIND_REBUILD,
		store.RequestRetry:      urdrv1.RequestKind_REQUEST_KIND_RETRY,
		store.RequestResume:     urdrv1.RequestKind_REQUEST_KIND_RESUME,
		store.RequestSkipFailed: urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED,
		store.RequestUnschedule: urdrv1.RequestKind_REQUEST_KIND_UNSCHEDULE,
		store.RequestPause:      urdrv1.RequestKind_REQUEST_KIND_PAUSE,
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

func requestMessage(r store.Request) *urdrv1.Request {
	b := urdrv1.Request_builder{
		Id:          r.ID,
		Kind:        requestKinds[r.Kind],
		Name:        r.Name,
		Position:    r.Position,
		Actor:       r.Actor,
		State:       requestStates[r.State],
		Error:       r.Error,
		RequestedAt: timestamppb.New(r.RequestedAt),
	}
	if !r.FinishedAt.IsZero() {
		b.FinishedAt = timestamppb.New(r.FinishedAt)
	}
	return b.Build()
}

// defaultPage is how many events ReadStream reads without a limit.
const defaultPage = 100

// ListStreams implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListStreams(ctx context.Context, req *urdrv1.ListStreamsRequest) (*urdrv1.ListStreamsResponse, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	if !reader.Readable(req.GetStreamType()) {
		return nil, notReadable(req.GetStreamType())
	}
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultPage
	}
	streams, err := s.store.Streams(ctx, store.StreamFilter{
		Type:   req.GetStreamType(),
		Prefix: req.GetIdPrefix(),
		After:  req.GetAfterId(),
		Limit:  limit,
	})
	if err != nil {
		return nil, engine.Failure(err)
	}
	out := make([]*urdrv1.StreamSummary, len(streams))
	for i, st := range streams {
		out[i] = urdrv1.StreamSummary_builder{
			StreamType: st.Stream.Type,
			StreamId:   st.Stream.ID,
			Version:    st.Version,
			UpdatedAt:  timestamppb.New(st.UpdatedAt),
		}.Build()
	}
	return urdrv1.ListStreamsResponse_builder{Streams: out}.Build(), nil
}

// ReadStream implements urdrv1connect.AdminServiceHandler.
func (s *Service) ReadStream(ctx context.Context, req *urdrv1.ReadStreamRequest) (*urdrv1.ReadStreamResponse, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	if !reader.Readable(req.GetStreamType()) {
		return nil, notReadable(req.GetStreamType())
	}
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultPage
	}
	ref := store.StreamRef{Type: req.GetStreamType(), ID: req.GetStreamId()}
	records, err := store.Collect(s.store.Load(ctx, ref, store.Range{After: req.GetAfter(), Before: req.GetBefore(), Newest: req.GetNewest(), Limit: limit}))
	if err != nil {
		return nil, engine.Failure(err)
	}
	events := make([]*urdrv1.AdminEvent, len(records))
	for i, r := range records {
		if events[i], err = reader.Event(r); err != nil {
			return nil, engine.Failure(err)
		}
	}
	return urdrv1.ReadStreamResponse_builder{Events: events}.Build(), nil
}

// GetEvent implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetEvent(ctx context.Context, req *urdrv1.GetEventRequest) (*urdrv1.GetEventResponse, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.store.Event(ctx, req.GetPosition())
	switch {
	case errors.Is(err, store.ErrUnknownPosition) || err == nil && !reader.Readable(r.Stream.Type):
		// An event that cannot be read is not told apart from none.
		return nil, connect.Errorf(connect.CodeNotFound, "no event that can be read is at %d", req.GetPosition())
	case err != nil:
		return nil, engine.Failure(err)
	}
	e, err := reader.Event(r)
	if err != nil {
		return nil, engine.Failure(err)
	}
	return urdrv1.GetEventResponse_builder{Event: e}.Build(), nil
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
	reader, err := s.watchReader(ctx, types)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.stopped, cancel)()

	// What sends holds mu: the events, and the checkpoints sent while it is
	// quiet. passed is the position of the last event sent or left out.
	var mu sync.Mutex
	var passed uint64
	var left int
	sentAt := time.Now()
	checkpoint := func(position uint64) error {
		left, sentAt = 0, time.Now()
		return stream.Send(urdrv1.WatchEventsResponse_builder{Checkpoint: position}.Build())
	}
	// What reads the events is read again now and then, for the stream
	// types a console reading the database learns of while it watches.
	readAt := time.Now()
	send := func(r store.Record) error {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(readAt) > time.Minute {
			if reader, err = s.watchReader(ctx, types); err != nil {
				return err
			}
			readAt = time.Now()
		}
		if (len(types) == 0 || slices.Contains(types, r.Stream.Type)) && reader.Readable(r.Stream.Type) {
			e, err := reader.Event(r)
			if err != nil {
				return engine.Failure(err)
			}
			left, sentAt = 0, time.Now()
			if err := stream.Send(urdrv1.WatchEventsResponse_builder{Event: e}.Build()); err != nil {
				return err
			}
			passed = r.Position
			return nil
		}
		passed = r.Position
		if left++; left == checkpointEvery {
			return checkpoint(r.Position)
		}
		return nil
	}

	after := req.GetAfter()
	if after != 0 {
		if _, _, err := s.store.ReadAfter(ctx, after, 0); errors.Is(err, store.ErrUnknownPosition) {
			return connect.Errorf(connect.CodeInvalidArgument, "no event at %d", after)
		} else if err != nil {
			return engine.Failure(err)
		}
	} else {
		latest, err := s.store.ReadLatest(ctx, max(int(req.GetLatest()), 1))
		if err != nil {
			return engine.Failure(err)
		}
		if len(latest) > 0 {
			after = latest[len(latest)-1].Position
		}
		if req.GetLatest() == 0 {
			latest = nil
		}
		for _, r := range latest {
			if err := send(r); err != nil {
				return err
			}
		}
	}
	passed = after
	// A checkpoint tells the client the watch has begun.
	if err := checkpoint(after); err != nil {
		return err
	}

	// A checkpoint goes out while it is quiet; one the client does not
	// take ends the watch, as it has gone.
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
	err = s.app.Tail(ctx, after, send)
	var ce *connect.Error
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.Errorf(connect.CodeInvalidArgument, "no event at %d", after)
	case ctx.Err() != nil:
		// The client went, or the server stops.
		return nil
	case errors.As(err, &ce):
		return err
	default:
		return engine.Failure(err)
	}
}

// watchReader returns what reads the events, refusing a stream type it
// cannot read.
func (s *Service) watchReader(ctx context.Context, types []string) (Events, error) {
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

// Follower is a reactor, with the partitions it runs in.
type Follower struct {
	Name       string
	Partitions int
}

// Status is how an application's background work is doing.
type Status struct {
	// Projections are the background projections and Reactors the
	// reactors' partitions, in the order given.
	Projections, Reactors []Progress
	// Overdue counts the scheduled commands that are due and not yet run.
	Overdue int
}

// Progress is how far a background projection or reactor partition is.
type Progress struct {
	Name     string
	Position uint64
	// Behind counts the events it has not passed yet, and Lag is how long
	// ago the oldest of them was stored (0 when it is caught up).
	Behind uint64
	Lag    time.Duration
	// Skipped counts the events it gave up on; a reactor's are all counted
	// on its first partition.
	Skipped int
	// Failure is what it fails on; zero when it runs fine.
	Failure store.Failure
	// Paused is whether its reactor is paused.
	Paused bool
}

// ReadStatus reads from the database how far the background projections
// and the reactors' partitions are, how they fail, which reactors are
// paused, and how many scheduled commands are overdue.
func ReadStatus(ctx context.Context, s store.Store, projections []string, reactors []Follower) (Status, error) {
	var out Status
	// Overdue is counted before and after the followers' progress, and
	// the larger count reported. A due command runs and leaves the
	// schedule after its events are stored, so the count before misses no
	// command whose events the progress misses; a reactor schedules in the
	// transaction that passes the event it reacts to, so the count after
	// misses no command scheduled by a reaction the progress shows. A
	// running command whose schedule is cancelled or replaced leaves it
	// before its events are stored, which neither count sees; nor does
	// one scheduled and run while the progress is read. urdrtest.Settle
	// reads Status twice for those.
	before, err := s.Overdue(ctx)
	if err != nil {
		return Status{}, engine.Failure(err)
	}
	list, err := s.Failures(ctx)
	if err != nil {
		return Status{}, engine.Failure(err)
	}
	failures := map[string]store.Failure{}
	for _, f := range list {
		failures[f.Name] = f
	}
	for _, name := range projections {
		p, err := progress(ctx, s, name, failures[name], name)
		if err != nil {
			return Status{}, err
		}
		out.Projections = append(out.Projections, p)
	}
	var paused []string
	if len(reactors) > 0 {
		if paused, err = s.Paused(ctx); err != nil {
			return Status{}, engine.Failure(err)
		}
	}
	for _, r := range reactors {
		for i := range r.Partitions {
			name := engine.PartitionName(r.Name, i, r.Partitions)
			// What a reactor gave up on is recorded under its name, and
			// counted on its first partition.
			skippedAs := ""
			if i == 0 {
				skippedAs = r.Name
			}
			p, err := progress(ctx, s, name, failures[name], skippedAs)
			if err != nil {
				return Status{}, err
			}
			p.Paused = slices.Contains(paused, r.Name)
			out.Reactors = append(out.Reactors, p)
		}
	}
	after, err := s.Overdue(ctx)
	if err != nil {
		return Status{}, engine.Failure(err)
	}
	out.Overdue = max(before, after)
	return out, nil
}

// progress reads how far the named projection or reactor partition is,
// with its failure and the events skipped under skippedAs (none when it is
// empty).
func progress(ctx context.Context, s store.Store, name string, f store.Failure, skippedAs string) (Progress, error) {
	p, err := s.Progress(ctx, name)
	if err != nil {
		return Progress{}, engine.Failure(fmt.Errorf("progress of %s: %w", name, err))
	}
	var skipped int
	if skippedAs != "" {
		list, err := s.Skipped(ctx, skippedAs)
		if err != nil {
			return Progress{}, engine.Failure(err)
		}
		skipped = len(list)
	}
	out := Progress{Name: name, Position: p.Position, Behind: p.Behind, Skipped: skipped, Failure: f}
	if !p.Oldest.IsZero() {
		out.Lag = max(time.Since(p.Oldest), 0)
	}
	return out, nil
}
