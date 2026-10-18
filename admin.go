package urdr

import (
	"context"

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
	for _, p := range s.app.inlines {
		if p.name == req.GetName() {
			return &urdrv1.RebuildProjectionResponse{}, p.Rebuild(ctx)
		}
	}
	b, err := s.background(req.GetName())
	if err != nil {
		return nil, err
	}
	return &urdrv1.RebuildProjectionResponse{}, b.Rebuild(ctx)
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
	return &urdrv1.RetrySkippedEventResponse{}, f.Retry(ctx, req.GetPosition())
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
