// Package reacting registers groups for tests: one function for every event of a
// stream type in an Action, which has a handler per case, and a View that only
// advances.
package reacting

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr"
)

// Event is what a handler of OnEvery gets.
type Event[E proto.Message] struct {
	urdr.Envelope[E]
	// A is the context to send, schedule and run steps with.
	A urdr.ActionContext
}

// OnEvery registers fn for each case of the stream's events. The first case has
// the processing ID id, and the others have it with a slash and their name. All
// of them share the timers of id.
func OnEvery[S urdr.State[S, E], E proto.Message](action *urdr.Action, stream *urdr.Stream[S, E], id string, fn func(context.Context, Event[E]) error, opts ...urdr.ActionOption) {
	var union E
	cases := union.ProtoReflect().Descriptor().Oneofs().Get(0).Fields()
	for i := range cases.Len() {
		c := cases.Get(i)
		name, opts := id, opts
		if i > 0 {
			name += "/" + string(c.Name())
			opts = append(slices.Clone(opts), urdr.WithTimersOf(id))
		}
		urdr.On(action, stream, caseOf[E](c), name, func(ctx context.Context, a urdr.ActionContext, event proto.Message) error {
			e := union.ProtoReflect().New()
			e.Set(c, protoreflect.ValueOfMessage(event.ProtoReflect()))
			return fn(ctx, Event[E]{A: a, Envelope: urdr.Envelope[E]{
				ID: a.ID, Type: a.Type, Version: a.Version, Position: a.Position(), RecordedAt: a.RecordedAt, Metadata: a.Metadata,
				Event: e.Interface().(E),
			}})
		}, opts...)
	}
}

// caseOf returns the message of the case, invalid for an event of another one.
func caseOf[E proto.Message](c protoreflect.FieldDescriptor) func(E) proto.Message {
	return func(e E) proto.Message {
		m := e.ProtoReflect()
		if m.WhichOneof(c.ContainingOneof()) == c {
			return m.Get(c).Message().Interface()
		}
		return m.NewField(c).Message().Type().Zero().Interface()
	}
}

// NewView registers a View that does nothing with the events of the stream, so
// that it only advances.
func NewView[S urdr.State[S, E], E proto.Message](app *urdr.App, name string, stream *urdr.Stream[S, E], opts ...urdr.GroupOption) *urdr.View {
	view := urdr.NewView(app, name, opts...)
	urdr.Observe(view, stream, func(context.Context, urdr.Delivery[E]) error { return nil })
	return view
}
