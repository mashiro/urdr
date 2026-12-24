package urdr

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
)

// View delivers events to an application-owned projection.
type View struct{ group }

// Action runs named handlers with stable identities for external effects.
type Action struct{ group }

// ReactionTarget is a View, Action or Reactor for urdrtest.React.
type ReactionTarget interface {
	engine.ReactionTarget[reactionStream]
}

type group struct {
	reactionRunner
	r *Reactor
}

func (*group) follower() {}

// SkipFailed asks the Cell to skip an event only if all its handlers in
// this Action are optional and no send at the position is pending.
func (a *Action) SkipFailed(ctx context.Context, position string) error {
	return a.r.SkipFailed(ctx, position)
}

// Await waits until the group has handled every event of the command that
// returned token, as Reactor.Await does. Filtered events count as handled.
func (g group) Await(ctx context.Context, token string) error { return g.r.Await(ctx, token) }

// Pause stops new grants. Outstanding work may still finish.
func (g group) Pause(ctx context.Context) error { return g.r.Pause(ctx) }

// Resume allows the group to acquire grants again.
func (g group) Resume(ctx context.Context) error { return g.r.Resume(ctx) }

// Err returns the failures this process knows, as Reactor.Err does. A group that
// Run left out returns how its contract differs from the registered one.
func (g group) Err() error { return g.r.Err() }

func newGroup(app *App, name string, view bool, opts []ReactorOption) group {
	checkFollowerName(name)
	return addGroup(app, name, view, opts)
}

// addGroup is newGroup for a name that urdr builds itself.
func addGroup(app *App, name string, view bool, opts []ReactorOption) group {
	if !cellatomic.ValidName(name) {
		panic("urdr: invalid group name")
	}
	r := newReactor(app, name, opts...)
	if view && r.giveUpAfter != 0 || r.start.reactor != "" {
		panic("urdr: a View cannot give up and fixed groups cannot copy progress")
	}
	r.contract = v.GroupContract_builder{View: view, GiveUpAfterNanos: int64(r.giveUpAfter), Revision: r.version, ShardOrder: r.maxParked == 0}.Build()
	r.version = 0
	return group{r.reactionRunner, r}
}

// NewView registers a projection group with a fixed handler contract.
// Register one observer per stream type. A batch observer owns the group.
func NewView(app *App, name string, opts ...ReactorOption) *View {
	g := &View{newGroup(app, name, true, opts)}
	g.r.owner = g
	return g
}

// NewAction registers a group of effects. Register each handler with On.
// Workers with a different contract cannot acquire this group's progress.
func NewAction(app *App, name string, opts ...ReactorOption) *Action {
	g := &Action{newGroup(app, name, false, opts)}
	g.r.owner = g
	return g
}

// ActionContext identifies the source of a named action.
type ActionContext struct {
	ID           string
	Type         string
	Version      uint64
	position     string
	processingID string
	sends        *actionSends
}

// Position returns the source event's opaque position.
func (a ActionContext) Position() string { return a.position }

// Effect returns a stable idempotency key for the destination. The same
// event and processing ID produce the same key across retries. The caller
// must keep the destination and request fixed and arrange deduplication.
// It panics on an invalid name, so make name a constant. Use ItemEffect for a
// value of the event.
func (a ActionContext) Effect(name string) string { return a.effect(name, "", 0) }

// ItemEffect distinguishes multiple items of one effect on the same event. The
// item can be any string, also an empty one, whose key differs from Effect's.
// Items that are equal share a key.
func (a ActionContext) ItemEffect(name, item string) string {
	if item == "" {
		return a.effect(name, item, emptyItem)
	}
	return a.effect(name, item, 0)
}

// emptyItem stands in the key for an item that is there and empty. No stream
// has as many versions, so it is apart from the keys of reactions too.
const emptyItem = math.MaxUint64

func (a ActionContext) effect(name, item string, variant uint64) string {
	switch {
	case a.processingID == "":
		panic("urdr: an effect needs the ActionContext of an Action's handler (urdrtest.React runs a handler in a test)")
	case a.position == "":
		panic("urdr: an effect needs the event's position: set Envelope.Position in urdrtest.React")
	case !cellatomic.ValidName(name):
		panic("urdr: invalid effect name")
	}
	return idempotency.Key(a.position, a.processingID, item, variant, name)
}

// ActionOption sets a policy for one handler registered with On.
type ActionOption func(*actionOptions)

type actionOptions struct{ optional bool }

// WithOptionalProcessing lets a handler decline its own work with Skip.
// Other handlers still run. A retry can call this handler again. The
// handler does not become an emission obligation with WithRequiredProcessing.
func WithOptionalProcessing() ActionOption {
	return func(o *actionOptions) { o.optional = true }
}

// On registers a handler for one event case. processingID identifies the
// same work in every deployment of this Cell. Return nil only after the
// destination confirms the effect. Delivery is at least once.
func On[S State[S, E], E, V proto.Message](action *Action, stream *Stream[S, E], get func(E) V, processingID string, fn func(context.Context, ActionContext, V) error, opts ...ActionOption) {
	r := action.r
	if stream.app != r.app || fn == nil || get == nil || !cellatomic.ValidName(processingID) {
		panic("urdr: invalid action handler")
	}
	if r.app.processors[processingID] {
		panic("urdr: duplicate processing ID " + processingID)
	}
	cases := []string{string(selectedCase(stream.oneof, get).Name())}
	r.addGroupHandler(stream.typ, cases, processingID)
	r.app.processors[processingID] = true
	var o actionOptions
	for _, opt := range opts {
		opt(&o)
	}
	handlers := r.contract.GetHandlers()
	handlers[len(handlers)-1].SetOptionalProcessing(o.optional)
	react(r, stream, cases, func(ctx context.Context, re Reaction[E]) error {
		e := get(re.Event)
		if !e.ProtoReflect().IsValid() {
			return nil
		}
		a := ActionContext{ID: re.ID, Type: re.Type, Version: re.Version, position: re.Position, processingID: processingID}
		grant, _ := ctx.Value(actionGrantKey{}).(*actionGrant)
		if grant != nil {
			a.sends = &actionSends{grant: grant}
		}
		err := fn(ctx, a, e)
		if o.optional && errors.As(err, new(skipError)) {
			err = nil
		}
		if a.sends != nil {
			return a.sends.close(err)
		}
		return err
	})
}

// selectedCase returns the one case of a union that get returns.
func selectedCase[E, V proto.Message](oneof protoreflect.OneofDescriptor, get func(E) V) protoreflect.FieldDescriptor {
	var selected protoreflect.FieldDescriptor
	fields := oneof.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		var zero E
		e := zero.ProtoReflect().New()
		e.Set(f, e.NewField(f))
		taken, ok := returnsFor(get, e.Interface().(E))
		if !ok {
			panic("urdr: invalid case getter")
		}
		if taken && selected != nil {
			panic("urdr: expected a getter for one event case")
		}
		if taken {
			selected = f
		}
	}
	if selected == nil {
		panic("urdr: expected a getter for one event case")
	}
	return selected
}

func (r *Reactor) addGroupHandler(typ string, cases []string, processingID string) {
	if r.contract == nil {
		return
	}
	r.app.register("adding a handler to " + r.name)
	if r.batch != nil && r.bind == nil {
		panic("urdr: a batch observer needs its own group")
	}
	if r.contract.GetView() && len(r.handlers[typ]) > 0 {
		panic("urdr: duplicate View stream " + typ)
	}
	if cases == nil {
		cases = slices.Sorted(maps.Keys(casesOf(r.app.streams[typ])))
	}
	h := v.GroupHandler_builder{StreamType: typ, EventUnion: string(r.app.streams[typ].Parent().FullName()), Cases: cases, ProcessingId: processingID}.Build()
	r.contract.SetHandlers(append(r.contract.GetHandlers(), h))
}

func (r *Reactor) handlerError(err error) error {
	if r.contract != nil && errors.As(err, new(skipError)) {
		return fmt.Errorf("urdr: group %q cannot skip an event: %v", r.name, err)
	}
	return err
}
