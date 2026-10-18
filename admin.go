package urdr

import (
	"context"
	"errors"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// adminService operates an application over Connect (AdminServer): its
// status, its projections, skipped events and the streams of the stream
// types AdminStreams names.
type adminService struct {
	app     *App
	streams map[string]exposure
}

var _ urdrv1connect.AdminServiceHandler = (*adminService)(nil)

// newAdminService returns an adminService that reads the streams of the
// stream types it exposes.
func newAdminService(app *App, streams ...Exposed) *adminService {
	exposed := map[string]exposure{}
	for _, s := range streams {
		x := s.exposed()
		exposed[x.typ] = x
	}
	return &adminService{app: app, streams: exposed}
}

// GetApplication implements urdrv1connect.AdminServiceHandler.
func (s *adminService) GetApplication(context.Context, *urdrv1.GetApplicationRequest) (*urdrv1.GetApplicationResponse, error) {
	return urdrv1.GetApplicationResponse_builder{Application: s.app.application()}.Build(), nil
}

// GetStatus implements urdrv1connect.AdminServiceHandler.
func (s *adminService) GetStatus(ctx context.Context, _ *urdrv1.GetStatusRequest) (*urdrv1.GetStatusResponse, error) {
	st, err := s.app.Status(ctx)
	if err != nil {
		return nil, err
	}
	return urdrv1.GetStatusResponse_builder{
		Projections: progressMessages(st.Projections),
		Reactors:    progressMessages(st.Reactors),
		Overdue:     uint32(st.Overdue),
	}.Build(), nil
}

func progressMessages(ps []Progress) []*urdrv1.Progress {
	out := make([]*urdrv1.Progress, len(ps))
	for i, p := range ps {
		var msg string
		if p.Err != nil {
			msg = p.Err.Error()
		}
		b := urdrv1.Progress_builder{
			Name:     p.Name,
			Position: p.Position,
			Behind:   p.Behind,
			Lag:      durationpb.New(p.Lag),
			Skipped:  uint32(p.Skipped),
			Error:    msg,
			Stopped:  p.Stopped,
			Failing:  p.Failing,
		}
		if p.Err != nil {
			b.Since, b.UpdatedAt = timestamppb.New(p.Since), timestamppb.New(p.UpdatedAt)
		}
		out[i] = b.Build()
	}
	return out
}

// RebuildProjection implements urdrv1connect.AdminServiceHandler.
func (s *adminService) RebuildProjection(ctx context.Context, req *urdrv1.RebuildProjectionRequest) (*urdrv1.RebuildProjectionResponse, error) {
	name := req.GetName()
	var reset bool
	switch i := slices.IndexFunc(s.app.inlines, func(p *Inline) bool { return p.name == name }); {
	case i >= 0:
		reset = s.app.inlines[i].reset != nil
	default:
		b, err := s.background(name)
		if err != nil {
			return nil, err
		}
		reset = b.reset != nil
	}
	if !reset {
		return nil, errNoReset(name)
	}
	id, err := s.request(ctx, store.Request{Kind: store.RequestRebuild, Name: name})
	if err != nil {
		return nil, err
	}
	return urdrv1.RebuildProjectionResponse_builder{RequestId: id}.Build(), nil
}

// ResumeProjection implements urdrv1connect.AdminServiceHandler.
func (s *adminService) ResumeProjection(ctx context.Context, req *urdrv1.ResumeProjectionRequest) (*urdrv1.ResumeProjectionResponse, error) {
	b, err := s.background(req.GetName())
	if err != nil {
		return nil, err
	}
	return &urdrv1.ResumeProjectionResponse{}, b.Resume(ctx)
}

// SkipFailedEvent implements urdrv1connect.AdminServiceHandler.
func (s *adminService) SkipFailedEvent(ctx context.Context, req *urdrv1.SkipFailedEventRequest) (*urdrv1.SkipFailedEventResponse, error) {
	b, err := s.background(req.GetName())
	if err != nil {
		return nil, err
	}
	return &urdrv1.SkipFailedEventResponse{}, b.skipFailed(ctx, req.GetPosition())
}

// ListSkippedEvents implements urdrv1connect.AdminServiceHandler.
func (s *adminService) ListSkippedEvents(ctx context.Context, req *urdrv1.ListSkippedEventsRequest) (*urdrv1.ListSkippedEventsResponse, error) {
	f, err := s.follower(req.GetName())
	if err != nil {
		return nil, err
	}
	skipped, err := f.Skipped(ctx)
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
func (s *adminService) RetrySkippedEvent(ctx context.Context, req *urdrv1.RetrySkippedEventRequest) (*urdrv1.RetrySkippedEventResponse, error) {
	f, err := s.follower(req.GetName())
	if err != nil {
		return nil, err
	}
	skipped, err := f.Skipped(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(skipped, func(sk Skipped) bool { return sk.Position == req.GetPosition() }) {
		return nil, connect.Errorf(connect.CodeNotFound, "%s did not skip the event at %d", req.GetName(), req.GetPosition())
	}
	id, err := s.request(ctx, store.Request{Kind: store.RequestRetry, Name: req.GetName(), Position: req.GetPosition()})
	if err != nil {
		return nil, err
	}
	return urdrv1.RetrySkippedEventResponse_builder{RequestId: id}.Build(), nil
}

// request records a request by the actor in ctx.
func (s *adminService) request(ctx context.Context, r store.Request) (uint64, error) {
	r.Actor = ActorFrom(ctx)
	id, err := s.app.engine.Store.Request(ctx, r)
	if err != nil {
		return 0, engine.Failure(err)
	}
	return id, nil
}

// defaultRequests is how many requests ListRequests lists without a limit.
const defaultRequests = 100

// ListRequests implements urdrv1connect.AdminServiceHandler.
func (s *adminService) ListRequests(ctx context.Context, req *urdrv1.ListRequestsRequest) (*urdrv1.ListRequestsResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultRequests
	}
	rs, err := s.app.engine.Store.Requests(ctx, store.RequestFilter{Name: req.GetName(), Before: req.GetBefore(), Limit: limit})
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
func (s *adminService) GetRequest(ctx context.Context, req *urdrv1.GetRequestRequest) (*urdrv1.GetRequestResponse, error) {
	r, err := s.requestByID(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetRequestResponse_builder{Request: requestMessage(r)}.Build(), nil
}

// CancelRequest implements urdrv1connect.AdminServiceHandler.
func (s *adminService) CancelRequest(ctx context.Context, req *urdrv1.CancelRequestRequest) (*urdrv1.CancelRequestResponse, error) {
	if _, err := s.requestByID(ctx, req.GetId()); err != nil {
		return nil, err
	}
	switch err := s.app.engine.Store.CancelRequest(ctx, req.GetId()); {
	case errors.Is(err, store.ErrNotPending):
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "request %d is not pending", req.GetId())
	case err != nil:
		return nil, engine.Failure(err)
	}
	return &urdrv1.CancelRequestResponse{}, nil
}

func (s *adminService) requestByID(ctx context.Context, id uint64) (store.Request, error) {
	if id == 0 {
		return store.Request{}, connect.Errorf(connect.CodeInvalidArgument, "a request's id is not 0")
	}
	rs, err := s.app.engine.Store.Requests(ctx, store.RequestFilter{ID: id})
	if err != nil {
		return store.Request{}, engine.Failure(err)
	}
	if len(rs) == 0 {
		return store.Request{}, connect.Errorf(connect.CodeNotFound, "no request has the id %d", id)
	}
	return rs[0], nil
}

func requestMessage(r store.Request) *urdrv1.Request {
	kinds := map[store.RequestKind]urdrv1.RequestKind{
		store.RequestRebuild: urdrv1.RequestKind_REQUEST_KIND_REBUILD,
		store.RequestRetry:   urdrv1.RequestKind_REQUEST_KIND_RETRY,
	}
	states := map[store.RequestState]urdrv1.RequestState{
		store.RequestPending:   urdrv1.RequestState_REQUEST_STATE_PENDING,
		store.RequestRunning:   urdrv1.RequestState_REQUEST_STATE_RUNNING,
		store.RequestSucceeded: urdrv1.RequestState_REQUEST_STATE_SUCCEEDED,
		store.RequestFailed:    urdrv1.RequestState_REQUEST_STATE_FAILED,
		store.RequestCanceled:  urdrv1.RequestState_REQUEST_STATE_CANCELED,
		store.RequestExpired:   urdrv1.RequestState_REQUEST_STATE_EXPIRED,
	}
	b := urdrv1.Request_builder{
		Id:          r.ID,
		Kind:        kinds[r.Kind],
		Name:        r.Name,
		Position:    r.Position,
		Actor:       r.Actor,
		State:       states[r.State],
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

// ReadStream implements urdrv1connect.AdminServiceHandler.
func (s *adminService) ReadStream(ctx context.Context, req *urdrv1.ReadStreamRequest) (*urdrv1.ReadStreamResponse, error) {
	x, ok := s.streams[req.GetStreamType()]
	if !ok {
		return nil, connect.Errorf(connect.CodeNotFound, "no stream type %q is exposed", req.GetStreamType())
	}
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultPage
	}
	ref := store.StreamRef{Type: x.typ, ID: req.GetStreamId()}
	records, err := s.app.engine.Store.Load(ctx, ref, store.Range{After: req.GetAfter(), Limit: limit})
	if err != nil {
		return nil, engine.Failure(err)
	}
	events := make([]*urdrv1.Event, len(records))
	for i, r := range records {
		if events[i], err = x.message(r); err != nil {
			return nil, engine.Failure(err)
		}
	}
	return urdrv1.ReadStreamResponse_builder{Events: events}.Build(), nil
}

func (s *adminService) background(name string) (*Background, error) {
	for _, b := range s.app.background {
		if b.name == name {
			return b, nil
		}
	}
	return nil, connect.Errorf(connect.CodeNotFound, "no background projection is named %q", name)
}

// follower is a background projection or a reactor.
type follower interface {
	Skipped(ctx context.Context) ([]Skipped, error)
	Retry(ctx context.Context, position uint64) error
}

func (s *adminService) follower(name string) (follower, error) {
	for _, r := range s.app.reactors {
		if r.name == name {
			return r, nil
		}
	}
	return s.background(name)
}
