// Package urdrtest tests an urdr application: its command handlers as
// given, when, then, and its groups' reactions to an event, without a
// database, and its background work running against one.
//
//	urdrtest.Decide(t, Cart.RemoveItem, urdr.Events(added("apple", 2)), removeReq("apple")).
//		Then(removed("apple", 2))
//
// For a database to run against, see the store/postgres/postgrestest package.
package urdrtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/google/go-cmp/cmp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/ops"
)

// Decision is what a handler decided.
type Decision[S any, E proto.Message] struct {
	t testing.TB
	// Events are the events it decided, and State the state after them.
	Events []E
	State  S
	// Err is its rejection as a client would get it, or nil.
	Err *connect.Error
}

// Decide runs a command handler on the state the given events build (each
// applied in order, as stored events are), and returns what it decided.
// The handler's errors get the code a client would: a *connect.Error
// keeps its code, and any other error is Internal, not a decision, with
// its message kept for the test to show. An event a command could not
// store (one with no event set) is Internal too, as it is at runtime.
// Pass Upcast with the stream's upcaster for given events in an older
// shape.
func Decide[S urdr.State[S, E], E, C proto.Message](t testing.TB, decide urdr.Decide[S, E, C], given []E, cmd C, opts ...Option) Decision[S, E] {
	t.Helper()
	return DecideWith(t, func(state S, ctx context.Context, cmd C, _ struct{}) ([]E, error) {
		return decide(state, ctx, cmd)
	}, given, cmd, struct{}{}, opts...)
}

// DecideWith is Decide for a handler with an input (NewCommandWith): it
// runs the handler on the input as given, so no Load runs and the test
// needs nothing the Load would read.
func DecideWith[S urdr.State[S, E], E, C proto.Message, I any](t testing.TB, decide urdr.DecideWith[S, E, C, I], given []E, cmd C, in I, opts ...Option) Decision[S, E] {
	t.Helper()
	o := options(opts)
	var state S
	state = applyEvents(o, state, given)
	events, err := decide(state, o.context(t), cmd, in)
	if err == nil {
		err = check(events)
	}
	if err != nil {
		return Decision[S, E]{t: t, State: state, Err: rejection(err)}
	}
	state = applyEvents(o, state, events)
	return Decision[S, E]{t: t, Events: events, State: state}
}

// Option configures Decide and Decide2.
type Option func(*settings)

type settings struct {
	upcasts []func(proto.Message) (proto.Message, bool)
	actor   string
	ids     [2]string
	now     time.Time
}

// context is the context the handler runs in: the test's, with what the
// options give.
func (o *settings) context(t testing.TB) context.Context {
	now := o.now
	if now.IsZero() {
		now = time.Now()
	}
	ctx := engine.WithDecision(t.Context(), engine.Decision{Now: now, StreamID: o.ids[0]})
	if o.actor == "" {
		return ctx
	}
	return urdr.WithActor(ctx, o.actor)
}

// WithNow gives the time the handler decides at (urdr.Now). Without it, that is
// the time of the test.
func WithNow(now time.Time) Option {
	return func(o *settings) { o.now = now }
}

// WithID gives the id of the stream the handler decides on (urdr.StreamID).
// The id in the command is not used for it. For two streams, use WithIDs.
func WithID(id string) Option {
	return func(o *settings) { o.ids = [2]string{id, ""} }
}

// WithActor runs the handler as the actor (urdr.ActorFrom), as a request
// whose middleware set it with urdr.WithActor does.
func WithActor(actor string) Option {
	return func(o *settings) { o.actor = actor }
}

// WithIDs gives Decide2 and Decide2With the streams' ids, which the
// handler reads from its state (Both's AID and BID), and urdr.StreamID the
// first: the ids the command names, or the ones WithNewID would make for it.
func WithIDs(a, b string) Option {
	return func(o *settings) { o.ids = [2]string{a, b} }
}

func options(opts []Option) *settings {
	o := &settings{}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// Upcast passes the given and decided events of type E through fn, as
// Stream.Upcast does at runtime: pass the stream's upcaster, so that given
// events in an older shape build the state they do in production.
func Upcast[E proto.Message](fn func(E) E) Option {
	return func(o *settings) {
		o.upcasts = append(o.upcasts, func(m proto.Message) (proto.Message, bool) {
			e, ok := m.(E)
			if !ok {
				return m, false
			}
			return fn(e), true
		})
	}
}

// applyEvents folds both given and decided events in their current shape.
func applyEvents[S urdr.State[S, E], E proto.Message](o *settings, state S, events []E) S {
	for _, e := range events {
		state = state.Apply(current(o, e))
	}
	return state
}

// current returns an event in its current shape.
func current[E proto.Message](o *settings, e E) E {
	for _, up := range o.upcasts {
		if m, ok := up(e); ok {
			return m.(E)
		}
	}
	return e
}

// check fails as storing the events would.
func check[E proto.Message](events []E) error {
	for _, e := range events {
		oneofs := e.ProtoReflect().Descriptor().Oneofs()
		if oneofs.Len() == 0 {
			continue // not an event union; NewStream refuses it anyway
		}
		if _, err := engine.EncodeEvent(oneofs.Get(0), e); err != nil {
			return err
		}
	}
	return nil
}

// rejection is a handler's error with the code a client would get, and
// the message of an error that is not a *connect.Error kept for the test
// to show.
func rejection(err error) *connect.Error {
	if ce := new(connect.Error); errors.As(err, &ce) {
		return ce
	}
	return connect.NewError(engine.Failure(err).Code(), err.Error()).WithCause(err)
}

// Then fails the test unless the handler accepted the command and decided
// exactly the events (compared as protobuf messages).
func (d Decision[S, E]) Then(want ...E) Decision[S, E] {
	d.t.Helper()
	if d.Err != nil {
		d.t.Fatalf("the command was rejected (%v), want it accepted", d.Err)
	}
	if diff := diffEvents(d.Events, want); diff != "" {
		d.t.Errorf("decided events differ (-got +want):\n%s", diff)
	}
	return d
}

// ThenRejected fails the test unless the handler rejected the command with
// the code.
func (d Decision[S, E]) ThenRejected(code connect.Code) Decision[S, E] {
	d.t.Helper()
	if d.Err == nil {
		d.t.Fatalf("the command was accepted with %d events, want it rejected with %v", len(d.Events), code)
	}
	if d.Err.Code() != code {
		d.t.Errorf("the command was rejected with %v (%v), want %v", d.Err.Code(), d.Err.Message(), code)
	}
	return d
}

func diffEvents[E proto.Message](got, want []E) string {
	return cmp.Diff(got, want, protocmp.Transform())
}

// Decision2 is what a command on two streams decided.
type Decision2[A any, EA proto.Message, B any, EB proto.Message] struct {
	t testing.TB
	// EventsA and EventsB are the events it decided for each stream, and
	// State the states after them.
	EventsA []EA
	EventsB []EB
	State   urdr.Both[A, B]
	// Err is its rejection as a client would get it, or nil.
	Err *connect.Error
}

// Decide2 is Decide for a command on two streams: givenA and givenB build
// each stream's state.
func Decide2[A urdr.State[A, EA], EA proto.Message, B urdr.State[B, EB], EB proto.Message, C proto.Message](t testing.TB,
	decide urdr.Decide2[A, EA, B, EB, C], givenA []EA, givenB []EB, cmd C, opts ...Option) Decision2[A, EA, B, EB] {
	t.Helper()
	return Decide2With(t, func(state urdr.Both[A, B], ctx context.Context, cmd C, _ struct{}) ([]EA, []EB, error) {
		return decide(state, ctx, cmd)
	}, givenA, givenB, cmd, struct{}{}, opts...)
}

// Decide2With is Decide2 for a handler with an input (NewCommand2With), as
// DecideWith is for Decide.
func Decide2With[A urdr.State[A, EA], EA proto.Message, B urdr.State[B, EB], EB proto.Message, C proto.Message, I any](t testing.TB,
	decide urdr.Decide2With[A, EA, B, EB, C, I], givenA []EA, givenB []EB, cmd C, in I, opts ...Option) Decision2[A, EA, B, EB] {
	t.Helper()
	o := options(opts)
	state := urdr.Both[A, B]{AID: o.ids[0], BID: o.ids[1]}
	state.A = applyEvents(o, state.A, givenA)
	state.B = applyEvents(o, state.B, givenB)
	ea, eb, err := decide(state, o.context(t), cmd, in)
	if err == nil {
		err = errors.Join(check(ea), check(eb))
	}
	if err != nil {
		return Decision2[A, EA, B, EB]{t: t, State: state, Err: rejection(err)}
	}
	state.A = applyEvents(o, state.A, ea)
	state.B = applyEvents(o, state.B, eb)
	return Decision2[A, EA, B, EB]{t: t, EventsA: ea, EventsB: eb, State: state}
}

// Then fails the test unless the handler accepted the command and decided
// exactly the events for each stream.
func (d Decision2[A, EA, B, EB]) Then(wantA []EA, wantB []EB) Decision2[A, EA, B, EB] {
	d.t.Helper()
	if d.Err != nil {
		d.t.Fatalf("the command was rejected (%v), want it accepted", d.Err)
	}
	if diff := diffEvents(d.EventsA, wantA); diff != "" {
		d.t.Errorf("the first stream's events differ (-got +want):\n%s", diff)
	}
	if diff := diffEvents(d.EventsB, wantB); diff != "" {
		d.t.Errorf("the second stream's events differ (-got +want):\n%s", diff)
	}
	return d
}

// ThenRejected fails the test unless the handler rejected the command with
// the code.
func (d Decision2[A, EA, B, EB]) ThenRejected(code connect.Code) Decision2[A, EA, B, EB] {
	d.t.Helper()
	if d.Err == nil {
		d.t.Fatalf("the command was accepted, want it rejected with %v", code)
	}
	if d.Err.Code() != code {
		d.t.Errorf("the command was rejected with %v (%v), want %v", d.Err.Code(), d.Err.Message(), code)
	}
	return d
}

// Given stores events in the stream with the id, after those it has, so that a
// test of the whole application can start from them. The stream type is the
// generated constant, such as cartv1.CartStreamType. Migrate the app first.
//
//	urdrtest.Given(t, app, cartv1.CartStreamType, "42", added("apple", 2))
//
// No command handler or authorization runs, but the events are otherwise like
// those of a command: they claim unique values, and the app's groups handle
// them. Every 256 events are stored as one command and have its limits, such as
// 1 MiB in all. Given fails the test if the events cannot be stored.
func Given[E proto.Message](t testing.TB, app *urdr.App, streamType, id string, events ...E) {
	t.Helper()
	if len(events) == 0 {
		return
	}
	given := make([]proto.Message, len(events))
	for i, e := range events {
		given[i] = e
	}
	if err := engine.Appender(app)(t.Context(), streamType, id, given); err != nil {
		t.Fatalf("storing the events given for %s-%s: %v", streamType, id, err)
	}
}

// Run runs the app's background work (all of it, or what opts say, as
// App.Run) until the test ends.
func Run(t testing.TB, app *urdr.App, opts ...urdr.RunOption) {
	t.Helper()
	RunContext(t.Context(), t, app, opts...)
}

// RunContext is Run with the values of ctx in the work's context, such as
// a web framework's application that the reactions use; ctx ending does
// not stop it.
func RunContext(ctx context.Context, t testing.TB, app *urdr.App, opts ...urdr.RunOption) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		app.Run(ctx, opts...)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// SettleTimeout is how long Settle waits.
var SettleTimeout = 10 * time.Second

// Settle waits until every group of the app
// has passed every event stored so far and no scheduled command is
// overdue, so that the test can read their tables or check their side
// effects. It fails the test when a group has stopped, or when that
// does not happen within SettleTimeout (e.g. a reaction keeps failing).
// The app must be running (Run). It returns once two statuses read one
// after the other are settled at the same positions, since one status can
// miss a scheduled command scheduled and run while it is read. A command
// whose schedule is cancelled or replaced while it runs is missed if it
// still runs at both reads. A paused group (ops.Pause) is not
// waited for, since it passes no event until it is resumed: Settle
// returns with its events not reacted to, though a reaction that was in
// progress when it was paused may still be running.
func Settle(t testing.TB, app *urdr.App) {
	t.Helper()
	deadline := time.Now().Add(SettleTimeout)
	var settled []uint64 // the positions of the last status, if settled
	once := false
	for {
		s, err := ops.ReadStatus(t.Context(), app)
		if err != nil {
			t.Fatal(err)
		}
		var waiting, failing []string
		for _, p := range s.Groups {
			if p.Behind > 0 && !p.Paused {
				waiting = append(waiting, fmt.Sprintf("%s (%d behind)", p.Name, p.Behind))
				if p.Err != nil {
					failing = append(failing, fmt.Sprintf("%s: %v", p.Name, p.Err))
				}
			}
		}
		if len(waiting) == 0 && s.Overdue == 0 {
			var at []uint64
			for _, p := range s.Groups {
				at = append(at, p.TotalEvents)
			}
			if once && slices.Equal(at, settled) {
				return
			}
			settled, once = at, true
		} else {
			once = false
		}
		if time.Now().After(deadline) {
			if len(failing) > 0 {
				t.Fatalf("background work did not settle: %s", strings.Join(failing, "; "))
			}
			t.Fatalf("background work did not settle within %v: waiting on %s; %d scheduled commands overdue",
				SettleTimeout, strings.Join(waiting, ", "), s.Overdue)
		}
		select {
		case <-t.Context().Done():
			t.Fatal(errors.New("the test ended while settling"))
		case <-time.After(10 * time.Millisecond):
		}
	}
}
