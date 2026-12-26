package urdr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// View delivers events to an application-owned projection.
type View struct{ group }

// Action runs named handlers with stable identities for external effects.
type Action struct{ group }

// ReactionTarget is a View or an Action for urdrtest.React.
type ReactionTarget interface {
	engine.ReactionTarget[reactionStream]
}

type group struct {
	reactionRunner
	groupAccess
	r *reactor
}

func (*group) follower() {}

// Await waits until the group has handled every event of the command that
// returned token. Filtered events count as handled.
func (g group) Await(ctx context.Context, token string) error { return g.r.Await(ctx, token) }

// Err returns the failures this process knows. A group that
// Run left out returns how its contract differs from the registered one.
func (g group) Err() error { return g.r.Err() }

func newGroup(app *App, name string, view bool, opts []GroupOption) group {
	checkFollowerName(name)
	return addGroup(app, name, view, opts)
}

// addGroup is newGroup for a name that urdr builds itself.
func addGroup(app *App, name string, view bool, opts []GroupOption) group {
	if !cellatomic.ValidName(name) {
		panic("urdr: invalid group name")
	}
	r := newReactor(app, name, opts...)
	if view && r.giveUpAfter != 0 || r.start.reactor != "" {
		panic("urdr: a View cannot give up and fixed groups cannot copy progress")
	}
	r.contract = v.GroupContract_builder{View: view, GiveUpAfterNanos: int64(r.giveUpAfter), Revision: r.version, ShardOrder: r.maxParked == 0}.Build()
	r.version = 0
	return group{r.reactionRunner, r.operated(), r}
}

// NewView registers a projection group with a fixed handler contract.
// Register one observer per stream type. A batch observer owns the group.
func NewView(app *App, name string, opts ...GroupOption) *View {
	g := &View{newGroup(app, name, true, opts)}
	g.r.owner = g
	return g
}

// NewAction registers a group of effects. Register each handler with On.
// Workers with a different contract cannot acquire this group's progress.
func NewAction(app *App, name string, opts ...GroupOption) *Action {
	g := &Action{newGroup(app, name, false, opts)}
	g.r.owner = g
	return g
}

// ActionContext identifies the source of a named action.
type ActionContext struct {
	ID      string
	Type    string
	Version uint64
	// RecordedAt is when the event was recorded (Envelope.RecordedAt).
	RecordedAt time.Time
	// Metadata tells which command appended the event, and who acted.
	Metadata     Metadata
	position     string
	processingID string
	timerOwner   string
	names        *handlerNames
	sends        *actionSends
	c            *cause
}

// Position returns the source event's opaque position.
func (a ActionContext) Position() string { return a.position }

// Effect returns a stable idempotency key for the destination. The same
// event and processing ID produce the same key across retries. The caller
// must keep the destination and request fixed and arrange deduplication, unless
// it passes the name to a Send, which does both.
// It panics on an invalid name, so make name a constant. Use ItemEffect for a
// value of the event.
func (a ActionContext) Effect(name string) string { return a.effectKey(a.names.effect(name), nil) }

// ItemEffect distinguishes multiple items of one effect on the same event. The
// item can be any string, also an empty one, whose key differs from Effect's.
// Items that are equal share a key.
func (a ActionContext) ItemEffect(name, item string) string {
	return a.effectKey(a.names.effect(name), &item)
}

// emptyItem stands in the key for an item that is there and empty. No stream
// has as many versions, so it is apart from the keys of reactions too.
const emptyItem = math.MaxUint64

// effectKey is Effect without an item, and ItemEffect with one, for the stored
// name of an effect.
func (a ActionContext) effectKey(stored string, item *string) string {
	switch {
	case item == nil:
		return a.effect(stored, "", 0)
	case *item == "":
		return a.effect(stored, "", emptyItem)
	default:
		return a.effect(stored, *item, 0)
	}
}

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

type actionOptions struct {
	waits    []viewWait
	optional bool
	timersOf string
	// storedName and storedEffects are of WithStoredName and WithStoredEffect.
	storedName    string
	renamed       bool
	storedEffects map[string]string
}

// WithOptionalProcessing lets a handler decline its own work with Skip.
// Other handlers still run. A retry can call this handler again. The
// handler does not become an emission obligation with WithRequiredProcessing.
func WithOptionalProcessing() ActionOption {
	return func(o *actionOptions) { o.optional = true }
}

// WithTimersOf makes the handler change the timers of another handler of the
// same Action instead of timers of its own. Use it where one event schedules a
// timer and another one cancels it. Register the owner first. The two handlers
// must stay in one group.
func WithTimersOf(processingID string) ActionOption {
	if !cellatomic.ValidName(processingID) {
		panic("urdr: WithTimersOf needs a processing ID")
	}
	return func(o *actionOptions) { o.timersOf = processingID }
}

// WithStoredName renames a handler. The processing ID passed to On becomes the
// name in the code, and processingID stays the one that the Cell stores: the
// first name that the handler ever had, also after a second rename. Progress,
// effects, steps and timers go on, also while releases with either name run.
// Keep the option for good. Without it, the handler is another one.
//
// No other handler may have either name. Operations of package ops take the
// stored name.
func WithStoredName(processingID string) ActionOption {
	return func(o *actionOptions) {
		if o.renamed {
			panic(fmt.Sprintf("urdr: two stored names for a handler, %q and %q: keep the first that it ever had", o.storedName, processingID))
		}
		o.storedName, o.renamed = processingID, true
	}
}

// WithStoredEffect renames an effect or a step of the handler. name is the one in
// the code, and stored the first that it ever had, also after a second rename. An
// event that an earlier release began goes on, and nothing happens twice. Keep
// the option for good: this release stores that name too, so without the option an
// event that it began would do the effect again.
//
// The handler may not use stored for another effect or step: the option or the
// call panics. An effect and a step with the same name are renamed together. To
// have a rejected command decided again, give the effect a new name without this
// option.
func WithStoredEffect(name, stored string) ActionOption {
	return func(o *actionOptions) {
		if o.storedEffects == nil {
			o.storedEffects = map[string]string{}
		}
		if _, ok := o.storedEffects[name]; ok {
			panic(fmt.Sprintf("urdr: two stored names for the effect %q", name))
		}
		o.storedEffects[name] = stored
	}
}

// On registers a handler for one event case. processingID identifies the
// same work in every deployment of this Cell. Return nil only after the
// destination confirms the effect. Delivery is at least once. WithPublicView and
// WithAppliedView make the handler wait for a View.
func On[S State[S, E], E, V proto.Message](action *Action, stream *Stream[S, E], get func(E) V, processingID string, fn func(context.Context, ActionContext, V) error, opts ...ActionOption) {
	if fn == nil {
		panic("urdr: invalid action handler")
	}
	onAction(action, stream, get, processingID, opts, fn)
}

// onAction registers a handler and returns its part of the contract.
func onAction[S State[S, E], E, V proto.Message](action *Action, stream *Stream[S, E], get func(E) V, processingID string, opts []ActionOption, fn func(context.Context, ActionContext, V) error) *v.GroupHandler {
	r := action.r
	if stream.app != r.app || get == nil || !cellatomic.ValidName(processingID) {
		panic("urdr: invalid action handler")
	}
	var o actionOptions
	for _, opt := range opts {
		opt(&o)
	}
	names := newHandlerNames(processingID, o)
	processingID = names.stored
	owner := processingID
	if o.timersOf != "" {
		owner = o.timersOf
		if of := r.app.processors[owner]; of != nil && of.name == owner {
			owner = of.stored
		}
		if !slices.ContainsFunc(r.contract.GetHandlers(), func(h *v.GroupHandler) bool { return h.GetProcessingId() == owner && h.GetTimerOwner() == "" }) {
			panic(fmt.Sprintf("urdr: WithTimersOf(%q): register that handler on the Action %q first, with timers of its own", o.timersOf, r.name))
		}
	}
	cases := []string{string(selectedCase(stream.oneof, get).Name())}
	timersOf := ""
	if o.timersOf != "" {
		timersOf = owner
	}
	r.app.register("adding a handler to " + r.name)
	r.app.takeNames(names)
	r.addGroupHandler(stream.typ, cases, processingID, timersOf)
	handlers := r.contract.GetHandlers()
	registered := handlers[len(handlers)-1]
	registered.SetOptionalProcessing(o.optional)
	r.addWaits(stream.typ, o.waits, func(rec store.Record) bool {
		if r.prohibited(rec.Position, processingID) {
			return false
		}
		// An event that this release cannot read fails in the handler.
		e, err := stream.decode(rec)
		return err == nil && get(e).ProtoReflect().IsValid()
	})
	react(r, stream, cases, func(ctx context.Context, re reaction[E]) error {
		if r.prohibited(re.Position, processingID) {
			return nil
		}
		e := get(re.Event)
		if !e.ProtoReflect().IsValid() {
			return nil
		}
		a := ActionContext{ID: re.ID, Type: re.Type, Version: re.Version, RecordedAt: re.RecordedAt, Metadata: re.Metadata, position: re.Position, processingID: processingID, timerOwner: owner, names: names, c: re.c}
		grant, _ := ctx.Value(deliveryGrantKey{}).(*deliveryGrant)
		if grant != nil || re.c.effects != nil {
			a.sends = &actionSends{grant: grant}
		}
		err := fn(ctx, a, e)
		var skipped error
		if o.optional && errors.As(err, new(skipError)) {
			skipped, err = optionalSkip{err}, nil
		}
		if a.sends != nil {
			err = a.sends.close(err)
			if err != nil && a.sends.unreadStep() {
				re.c.unreadStep = true
			}
		}
		return cmp.Or(err, skipped)
	})
	return registered
}

// OnWithState is On for a handler that also takes the stream's state after the
// event, without the events that came later. Upcasters and snapshots apply as
// for a command. A state that cannot be read is retried, like an error of fn.
func OnWithState[S State[S, E], E, V proto.Message](action *Action, stream *Stream[S, E], get func(E) V, processingID string, fn func(context.Context, ActionContext, S, V) error, opts ...ActionOption) {
	if fn == nil {
		panic("urdr: invalid action handler")
	}
	On(action, stream, get, processingID, func(ctx context.Context, a ActionContext, event V) error {
		state, err := stream.stateAfter(ctx, a)
		if err != nil {
			return err
		}
		return fn(ctx, a, state, event)
	}, opts...)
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

func (r *reactor) addGroupHandler(typ string, cases []string, processingID, timerOwner string) {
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
	h := v.GroupHandler_builder{StreamType: typ, EventUnion: string(r.app.streams[typ].Parent().FullName()), Cases: cases, ProcessingId: processingID, TimerOwner: timerOwner}.Build()
	r.contract.SetHandlers(append(r.contract.GetHandlers(), h))
}

// optionalSkip is the Skip of a handler that may decline its work.
type optionalSkip struct{ error }

func (e optionalSkip) Unwrap() error { return e.error }

func (r *reactor) handlerError(err error) error {
	if r.contract != nil && errors.As(err, new(skipError)) && !errors.As(err, new(optionalSkip)) {
		return fmt.Errorf("urdr: group %q cannot skip an event: %v", r.name, err)
	}
	return err
}
