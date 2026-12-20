package urdr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

// Exposed is what an EventService sends, and a relay publishes, of a
// stream type: a *Stream, whose subscribers get its event union, upcast,
// or Expose's translation of one.
type Exposed interface {
	published() publication
}

// publication is how an EventService sends a stream type's events.
type publication struct {
	typ string
	// union is the full name of the message subscribers get.
	union string
	// cases are the union's cases.
	cases map[string]bool
	// encode returns a stored event as subscribers get it and its case, or
	// false when it is not sent.
	encode func(store.Record) (data []byte, c string, ok bool, err error)
	// translated is whether encode translates the stream type's union
	// (Expose), so that what the domain names stays inside.
	translated bool
	// authorize lets a subscriber have the events, or not (nil lets
	// everyone have them).
	authorize func(context.Context) *connect.Error
}

// allows returns why the subscriber may not have the events, or nil.
func (x publication) allows(ctx context.Context) *connect.Error {
	if x.authorize == nil {
		return nil
	}
	return x.authorize(ctx)
}

func (s *Stream[S, E]) published() publication {
	return publication{
		typ:   s.typ,
		union: string(s.oneof.Parent().FullName()),
		cases: casesOf(s.oneof),
		encode: func(r store.Record) ([]byte, string, bool, error) {
			e, err := s.decode(r)
			if err != nil {
				return nil, "", false, err
			}
			data, err := proto.Marshal(e)
			return data, caseOf(e, s.oneof), true, err
		},
	}
}

// Expose makes an EventService send a stream type's events translated into
// P, a union of the events other services may rely on: translate turns
// each event, upcast, into one of P's cases, or reports false to leave the
// event out. Subscribers get P, and ask for its cases by name, so the
// stream type's own union can change without changing what they see. The
// metadata they get leaves out the command and the actor, which name the
// domain's messages and people; translate puts in P what of them it means
// to share.
//
// An event keeps its stream, version and position, so a subscriber
// resumes after one as after any other, and a stream's versions have gaps
// where events are left out. translate runs for each of the stream type's
// events a subscription reads, in every subscription, so it gives the same
// message for the same envelope and reads nothing else. A nil message or
// one with no case set ends the subscription with Internal. Expose panics
// if P is not a message whose fields are all in one oneof.
func Expose[S State[S, E], E, P proto.Message](s *Stream[S, E], translate func(Envelope[E]) (P, bool)) Exposed {
	oneof := unionOf(descriptorOf[P]())
	return exposedAs{publication{
		typ:        s.typ,
		union:      string(oneof.Parent().FullName()),
		cases:      casesOf(oneof),
		translated: true,
		encode: func(r store.Record) ([]byte, string, bool, error) {
			e, err := s.decode(r)
			if err != nil {
				return nil, "", false, err
			}
			p, ok := translate(envelope(r, e))
			if !ok {
				return nil, "", false, nil
			}
			if !p.ProtoReflect().IsValid() {
				return nil, "", false, fmt.Errorf("urdr: translating %s version %d gave a nil %s", r.Stream, r.Version, oneof.Parent().FullName())
			}
			c := caseOf(p, oneof)
			if c == "" {
				return nil, "", false, fmt.Errorf("urdr: translating %s version %d gave a %s with no case set", r.Stream, r.Version, oneof.Parent().FullName())
			}
			data, err := proto.Marshal(p)
			return data, c, true, err
		},
	}}
}

// Authorized makes an EventService send the events of x only to the
// subscribers check lets in: it returns nil to let one in, and the error
// the subscription ends with otherwise (e.g. PermissionDenied), checked
// once, when the subscription starts, with its request's context (the
// actor of WithActor). A subscription naming x's stream type that check
// does not let in ends with its error; one naming no stream type gets the
// stream types it is let in to (whose checks return nil, PermissionDenied
// or Unauthenticated), and ends with the first error when that is none,
// or with any other error a check returns, such as an outage's. Authorized wraps a stream type, as it is or translated
// (Expose), or another Authorized, whose check runs after this one. It
// panics on a nil check.
func Authorized(x Exposed, check func(ctx context.Context) *connect.Error) Exposed {
	if check == nil {
		panic("urdr: Authorized given a nil check")
	}
	p := x.published()
	if inner := p.authorize; inner != nil {
		p.authorize = func(ctx context.Context) *connect.Error {
			if err := check(ctx); err != nil {
				return err
			}
			return inner(ctx)
		}
	} else {
		p.authorize = check
	}
	return exposedAs{p}
}

// exposedAs is a stream type as Expose or Authorized make an EventService
// send it.
type exposedAs struct{ p publication }

func (x exposedAs) published() publication { return x.p }

// casesOf returns the names of a union's cases.
func casesOf(oneof protoreflect.OneofDescriptor) map[string]bool {
	cases := map[string]bool{}
	fields := oneof.Fields()
	for i := range fields.Len() {
		cases[string(fields.Get(i).Name())] = true
	}
	return cases
}

// caseOf returns the name of the case a union holds, or "" for none.
func caseOf(m proto.Message, oneof protoreflect.OneofDescriptor) string {
	if f := m.ProtoReflect().WhichOneof(oneof); f != nil {
		return string(f.Name())
	}
	return ""
}

// Readable is a stream type whose streams an admin server reads: a
// *Stream.
type Readable interface {
	readable() exposure
}

// exposure is how an admin server reads a stream type's events and state.
type exposure struct {
	typ   string
	union string
	// decode returns a stored event's union, upcast.
	decode func(store.Record) (proto.Message, error)
	// state returns a stream's state at a version (the latest when 0) in
	// JSON, the state before that version's event (the initial state for
	// version 1), and the version it is at.
	state func(ctx context.Context, id string, version uint64) (json, previous string, at uint64, err error)
}

func (s *Stream[S, E]) readable() exposure {
	return exposure{
		typ:    s.typ,
		union:  string(s.oneof.Parent().FullName()),
		decode: func(r store.Record) (proto.Message, error) { return s.decode(r) },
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
// subscribers of a stream type with Authorized.
type EventService struct {
	app *App
	// streams maps each exposed stream type to how its events are sent.
	streams map[string]publication
}

var _ urdrv1connect.EventServiceHandler = (*EventService)(nil)

// NewEventService returns an EventService exposing the stream types. It
// panics if a stream type is exposed twice.
func NewEventService(app *App, streams ...Exposed) *EventService {
	if app.remote != nil && app.remote.cell == nil {
		app.singleStore("EventService")
	}
	exposed := map[string]publication{}
	for _, s := range streams {
		x := s.published()
		if _, ok := exposed[x.typ]; ok {
			panic(fmt.Sprintf("urdr: stream type %q is exposed twice", x.typ))
		}
		exposed[x.typ] = x
	}
	return &EventService{app: app, streams: exposed}
}

// checkpointEvery is how many events a subscription leaves out in a row
// before it sends a checkpoint.
const checkpointEvery = 100

// Subscribe implements urdrv1connect.EventServiceHandler.
func (s *EventService) Subscribe(ctx context.Context, req *urdrv1.SubscribeRequest, stream urdrv1connect.EventServiceSubscribeServerStream) error {
	f, err := s.filter(ctx, req)
	if err != nil {
		return err
	}
	var left int
	send := func(r store.Record, cursor string) error {
		x, ok := f.streams[r.Stream.Type]
		if ok {
			data, c, sent, err := x.encode(r)
			if err != nil {
				return engine.Failure(err)
			}
			if sent && (len(f.events) == 0 || f.events[r.Stream.Type+"."+c]) {
				left = 0
				return s.deliver(ctx, stream, x, r, data, cursor)
			}
		}
		if left++; left == checkpointEvery {
			left = 0
			return stream.Send(urdrv1.SubscribeResponse_builder{Cursor: cursor}.Build())
		}
		return nil
	}
	if s.app.remote != nil {
		tail := celltail.New(s.app.remote.cell, false, req.GetShards())
		if _, err = tail.Open(ctx, req.GetCursor(), 0); err == nil {
			err = tail.Follow(ctx, send)
		}
	} else {
		err = s.tailStore(ctx, req, send)
	}
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.NewError(connect.CodeInvalidArgument, "cursor is ahead of the event store")
	case ctx.Err() != nil:
		return nil
	default:
		return err
	}
}

// filter is what a subscription sends: the stream types, and the events
// as "<stream type>.<case>" (all of them when empty).
type filter struct {
	streams map[string]publication
	events  map[string]bool
}

func (s *EventService) filter(ctx context.Context, req *urdrv1.SubscribeRequest) (filter, error) {
	f := filter{streams: map[string]publication{}, events: map[string]bool{}}
	// Each stream type's check runs once.
	checked := map[string]*connect.Error{}
	allows := func(typ string) *connect.Error {
		err, ok := checked[typ]
		if !ok {
			err = s.streams[typ].allows(ctx)
			checked[typ] = err
		}
		return err
	}
	types := req.GetStreamTypes()
	for _, typ := range types {
		if _, ok := s.streams[typ]; !ok {
			return filter{}, connect.Errorf(connect.CodeInvalidArgument, "no stream type %q is exposed", typ)
		}
	}
	for _, name := range req.GetEvents() {
		typ, c, _ := strings.Cut(name, ".")
		if x, ok := s.streams[typ]; !ok || !x.cases[c] {
			return filter{}, connect.Errorf(connect.CodeInvalidArgument, "no exposed event is named %q", name)
		}
		if len(types) > 0 && !slices.Contains(types, typ) {
			return filter{}, connect.Errorf(connect.CodeInvalidArgument, "%q is not of the stream types asked for", name)
		}
		f.events[name] = true
		// An event named is of a stream type asked for.
		if len(types) == 0 {
			if err := allows(typ); err != nil {
				return filter{}, err
			}
		}
	}
	if len(types) > 0 {
		for _, typ := range types {
			if err := allows(typ); err != nil {
				return filter{}, err
			}
			f.streams[typ] = s.streams[typ]
		}
		return f, nil
	}
	// Every stream type the subscriber is let in to, in a fixed order so
	// that the error is the same each time. A check failing otherwise than
	// by denying (an outage) ends the subscription, rather than leave out
	// events the subscriber would pass over for good.
	var denied *connect.Error
	for _, typ := range slices.Sorted(maps.Keys(s.streams)) {
		if err := allows(typ); err != nil {
			if code := err.Code(); code != connect.CodePermissionDenied && code != connect.CodeUnauthenticated {
				return filter{}, err
			}
			if denied == nil {
				denied = err
			}
			continue
		}
		f.streams[typ] = s.streams[typ]
	}
	if len(f.streams) == 0 && denied != nil {
		return filter{}, denied
	}
	return f, nil
}

// deliver sends one event to a subscriber, in a span of the subscription
// that links to the command that appended the event: the delivery belongs to
// the subscriber's request, and the link leads back to where the event came
// from.
func (s *EventService) deliver(ctx context.Context, stream urdrv1connect.EventServiceSubscribeServerStream, x publication, r store.Record, data []byte, cursor string) (err error) {
	var links []trace.Link
	if sc := remote(r.TraceContext); sc.IsValid() {
		links = append(links, trace.Link{SpanContext: sc})
	}
	_, span := s.app.telemetry.tracer.Start(ctx, "urdr.deliver "+r.Stream.Type, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithLinks(links...), trace.WithAttributes(streamAttr(r.Stream.String()), eventAttr(r), eventKeyAttr(r.Key())))
	defer func() {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}()
	return stream.Send(urdrv1.SubscribeResponse_builder{Event: x.event(r, data), Cursor: cursor}.Build())
}

// event returns a stored event, with its union or its translation encoded
// as data, as the urdr.v1.Event subscribers and brokers get: without the
// command and the actor when it is translated.
func (x publication) event(r store.Record, data []byte) *urdrv1.Event {
	e := adminsvc.EventOf(r, x.union, data)
	if x.translated {
		e.GetMetadata().SetCommand("")
		e.GetMetadata().SetActor("")
	}
	return e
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

// event returns a stored event, with its union encoded as data, as the
// urdr.v1.Event the admin server returns.
func (x exposure) event(r store.Record, data []byte) *urdrv1.Event {
	return adminsvc.EventOf(r, x.union, data)
}
func (s *EventService) tailStore(ctx context.Context, req *urdrv1.SubscribeRequest, send func(store.Record, string) error) error {
	source, err := s.app.engine.Store.Source(ctx)
	if err != nil {
		return engine.Failure(err)
	}
	local, err := store.LocalPosition(source, req.GetCursor())
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	cursor, err := logcursor.Decode(local)
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, "invalid cursor").WithCause(err)
	}
	var shards []int16
	if raw := req.GetShards(); len(raw) > 0 {
		shards = make([]int16, len(raw))
		total := s.app.engine.Store.Shards()
		for i, sh := range raw {
			if int(sh) >= total {
				return connect.Errorf(connect.CodeInvalidArgument, "shard %d out of range [0, %d)", sh, total)
			}
			shards[i] = int16(sh)
		}
	}
	return s.app.engine.Tail(ctx, cursor, shards, func(r store.Record, cur logcursor.Cursor) error {
		r.Source = source
		return send(r, store.ScopePosition(source, cur.Encode()))
	})
}
