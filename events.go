package urdr

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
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
	// encode returns a stored event as subscribers get it: upcast.
	encode func(store.Record) ([]byte, error)
}

func (s *Stream[S, E]) exposed() exposure {
	return exposure{
		typ:   s.typ,
		union: string(s.oneof.Parent().FullName()),
		encode: func(r store.Record) ([]byte, error) {
			e, err := s.decode(r)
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
func (s *EventService) Subscribe(ctx context.Context, req *urdrv1.SubscribeRequest, stream urdrv1connect.EventServiceSubscribeServerStream) error {
	after := req.GetAfter()
	err := s.app.engine.Tail(ctx, after, func(r store.Record) error {
		x, ok := s.streams[r.Stream.Type]
		if !ok {
			return nil
		}
		return s.deliver(ctx, stream, x, r)
	})
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.Errorf(connect.CodeInvalidArgument, "no event at %d", after)
	case ctx.Err() != nil:
		return nil
	default:
		return err
	}
}

// deliver sends one event to a subscriber, in a span of the subscription
// that links to the command that appended the event: the delivery belongs to
// the subscriber's request, and the link leads back to where the event came
// from.
func (s *EventService) deliver(ctx context.Context, stream urdrv1connect.EventServiceSubscribeServerStream, x exposure, r store.Record) (err error) {
	var links []trace.Link
	if sc := remote(r.TraceContext); sc.IsValid() {
		links = append(links, trace.Link{SpanContext: sc})
	}
	_, span := s.app.telemetry.tracer.Start(ctx, "urdr.deliver "+r.Stream.Type, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithLinks(links...), trace.WithAttributes(streamAttr(r.Stream.String()), attribute.Int64("urdr.position", int64(r.Position))))
	defer func() {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}()
	e, err := x.message(r)
	if err != nil {
		return engine.Failure(err)
	}
	return stream.Send(urdrv1.SubscribeResponse_builder{Event: e}.Build())
}

// message returns a stored event as the urdr.v1.Event others get.
func (x exposure) message(r store.Record) (*urdrv1.Event, error) {
	data, err := x.encode(r)
	if err != nil {
		return nil, err
	}
	return urdrv1.Event_builder{
		StreamType: r.Stream.Type,
		StreamId:   r.Stream.ID,
		Version:    r.Version,
		Position:   r.Position,
		RecordedAt: timestamppb.New(r.RecordedAt),
		Event:      &anypb.Any{TypeUrl: "type.googleapis.com/" + x.union, Value: data},
		Metadata:   metadataMessage(r.Metadata),
	}.Build(), nil
}

func metadataMessage(m store.Metadata) *urdrv1.Metadata {
	return urdrv1.Metadata_builder{
		Command:       m.Command,
		RunId:         m.RunID,
		CausedBy:      m.CausedBy,
		CorrelationId: m.CorrelationID,
		Actor:         m.Actor,
	}.Build()
}
