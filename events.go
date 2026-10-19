package urdr

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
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
	// cases are the union's cases.
	cases map[string]bool
	// decode returns a stored event's union, upcast.
	decode func(store.Record) (proto.Message, error)
	// encode returns a stored event as subscribers get it, upcast, and its
	// case.
	encode func(store.Record) ([]byte, string, error)
	// state returns a stream's state at a version (the latest when 0) in
	// JSON, the state before that version's event (the initial state for
	// version 1), and the version it is at.
	state func(ctx context.Context, id string, version uint64) (json, previous string, at uint64, err error)
}

func (s *Stream[S, E]) exposed() exposure {
	cases := map[string]bool{}
	fields := s.oneof.Fields()
	for i := range fields.Len() {
		cases[string(fields.Get(i).Name())] = true
	}
	return exposure{
		typ:    s.typ,
		union:  string(s.oneof.Parent().FullName()),
		cases:  cases,
		decode: func(r store.Record) (proto.Message, error) { return s.decode(r) },
		encode: func(r store.Record) ([]byte, string, error) {
			e, err := s.decode(r)
			if err != nil {
				return nil, "", err
			}
			var c string
			if f := e.ProtoReflect().WhichOneof(s.oneof); f != nil {
				c = string(f.Name())
			}
			data, err := proto.Marshal(e)
			return data, c, err
		},
		state: func(ctx context.Context, id string, version uint64) (string, string, uint64, error) {
			state, at, err := s.StateAt(ctx, id, version)
			if err != nil {
				return "", "", 0, err
			}
			if at == 0 {
				return "", "", 0, connect.Errorf(connect.CodeNotFound, "%s has no events", s.ref(id))
			}
			var before S
			if at > 1 {
				if before, _, err = s.StateAt(ctx, id, at-1); err != nil {
					return "", "", 0, err
				}
			}
			out, err := s.statesJSON(id, state, before)
			if err != nil {
				return "", "", 0, err
			}
			return out[0], out[1], at, nil
		},
	}
}

// statesJSON returns a stream's states in JSON, each the same way, so that
// they compare: the snapshots' encoding when it is JSON for every one,
// which shows what encoding/json cannot, such as a proto message's fields,
// and encoding/json's otherwise.
func (s *Stream[S, E]) statesJSON(id string, states ...S) ([]string, error) {
	out := make([]string, len(states))
	for i, state := range states {
		data, err := s.encodeState(state)
		if err != nil || !json.Valid(data) {
			out = nil
			break
		}
		out[i] = string(data)
	}
	if out != nil {
		return out, nil
	}
	out = make([]string, len(states))
	for i, state := range states {
		data, err := json.Marshal(state)
		if err != nil {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s's state does not encode as JSON: %v", s.ref(id), err)
		}
		out[i] = string(data)
	}
	return out, nil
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

// checkpointEvery is how many events a subscription leaves out in a row
// before it sends a checkpoint.
const checkpointEvery = 100

// Subscribe implements urdrv1connect.EventServiceHandler.
func (s *EventService) Subscribe(ctx context.Context, req *urdrv1.SubscribeRequest, stream urdrv1connect.EventServiceSubscribeServerStream) error {
	f, err := s.filter(req)
	if err != nil {
		return err
	}
	after := req.GetAfter()
	var left int
	err = s.app.engine.Tail(ctx, after, func(r store.Record) error {
		x, ok := f.streams[r.Stream.Type]
		if ok {
			data, c, err := x.encode(r)
			if err != nil {
				return engine.Failure(err)
			}
			if len(f.events) == 0 || f.events[r.Stream.Type+"."+c] {
				left = 0
				return s.deliver(ctx, stream, x, r, data)
			}
		}
		if left++; left == checkpointEvery {
			left = 0
			return stream.Send(urdrv1.SubscribeResponse_builder{Checkpoint: r.Position}.Build())
		}
		return nil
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

// filter is what a subscription sends: the stream types, and the events
// as "<stream type>.<case>" (all of them when empty).
type filter struct {
	streams map[string]exposure
	events  map[string]bool
}

func (s *EventService) filter(req *urdrv1.SubscribeRequest) (filter, error) {
	f := filter{streams: s.streams, events: map[string]bool{}}
	if types := req.GetStreamTypes(); len(types) > 0 {
		f.streams = map[string]exposure{}
		for _, typ := range types {
			x, ok := s.streams[typ]
			if !ok {
				return filter{}, connect.Errorf(connect.CodeInvalidArgument, "no stream type %q is exposed", typ)
			}
			f.streams[typ] = x
		}
	}
	for _, name := range req.GetEvents() {
		typ, c, _ := strings.Cut(name, ".")
		if x, ok := s.streams[typ]; !ok || !x.cases[c] {
			return filter{}, connect.Errorf(connect.CodeInvalidArgument, "no exposed event is named %q", name)
		}
		if _, ok := f.streams[typ]; !ok {
			return filter{}, connect.Errorf(connect.CodeInvalidArgument, "%q is not of the stream types asked for", name)
		}
		f.events[name] = true
	}
	return f, nil
}

// deliver sends one event to a subscriber, in a span of the subscription
// that links to the command that appended the event: the delivery belongs to
// the subscriber's request, and the link leads back to where the event came
// from.
func (s *EventService) deliver(ctx context.Context, stream urdrv1connect.EventServiceSubscribeServerStream, x exposure, r store.Record, data []byte) (err error) {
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
	return stream.Send(urdrv1.SubscribeResponse_builder{Event: x.event(r, data)}.Build())
}

// admin returns a stored event as AdminService returns it: with its
// union, upcast, as JSON, or as stored and without JSON when it does not
// decode, so that one bad event does not hide the others.
func (x exposure) admin(r store.Record) *urdrv1.AdminEvent {
	e, err := x.decode(r)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, r.Data)}.Build()
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, r.Data)}.Build()
	}
	json, err := adminsvc.JSON(e, nil)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, data), Upcast: true}.Build()
	}
	return urdrv1.AdminEvent_builder{Event: x.event(r, data), Json: json, Upcast: true}.Build()
}

// event returns a stored event, encoded as subscribers get it, as the
// urdr.v1.Event others get.
func (x exposure) event(r store.Record, data []byte) *urdrv1.Event {
	return adminsvc.EventOf(r, x.union, data)
}
