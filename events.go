package urdr

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Exposed is a stream type an EventService sends: a *Stream.
type Exposed interface {
	exposed() exposure
}

// exposure is how an EventService sends a stream type's events.
type exposure struct {
	typ   string
	union string
	// encode returns a stored event as subscribers get it: upcast, with
	// its personal data opened.
	encode func(context.Context, store.Record) ([]byte, error)
}

func (s *Stream[S, E]) exposed() exposure {
	return exposure{
		typ:   s.typ,
		union: string(s.oneof.Parent().FullName()),
		encode: func(ctx context.Context, r store.Record) ([]byte, error) {
			e, err := s.decode(ctx, r)
			if err != nil {
				return nil, err
			}
			return proto.Marshal(e)
		},
	}
}

// EventService lets other services follow the events of the stream types it
// exposes. Mount it with urdrv1connect.NewEventServiceHandler; authorize
// subscribers with Connect interceptors.
type EventService struct {
	app *App
	// streams maps each exposed stream type to how its events are sent.
	streams map[string]exposure
}

var _ urdrv1connect.EventServiceHandler = (*EventService)(nil)

// NewEventService returns an EventService exposing the stream types.
func NewEventService(app *App, streams ...Exposed) *EventService {
	exposed := map[string]exposure{}
	for _, s := range streams {
		x := s.exposed()
		exposed[x.typ] = x
	}
	return &EventService{app: app, streams: exposed}
}

// Subscribe implements urdrv1connect.EventServiceHandler.
func (s *EventService) Subscribe(ctx context.Context, req *connect.Request[urdrv1.SubscribeRequest], stream *connect.ServerStream[urdrv1.SubscribeResponse]) error {
	after := req.Msg.GetAfter()
	err := s.app.engine.Tail(ctx, after, func(r store.Record) error {
		x, ok := s.streams[r.Stream.Type]
		if !ok {
			return nil
		}
		data, err := x.encode(ctx, r)
		if err != nil {
			return engine.Internal(err)
		}
		return stream.Send(urdrv1.SubscribeResponse_builder{Event: urdrv1.Event_builder{
			StreamType: r.Stream.Type,
			StreamId:   r.Stream.ID,
			Version:    r.Version,
			Position:   r.Position,
			RecordedAt: timestamppb.New(r.RecordedAt),
			Event:      &anypb.Any{TypeUrl: "type.googleapis.com/" + x.union, Value: data},
		}.Build()}.Build())
	})
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("no event at %d", after))
	case ctx.Err() != nil:
		return nil
	default:
		return err
	}
}
