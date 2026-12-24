package urdrtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Reacted is what a reactor did reacting to one event (React).
type Reacted struct {
	t testing.TB
	// Err is the error the reaction failed with, which Run would retry,
	// or nil. Commands sent before it are still listed (Sent), as they are
	// sent at runtime; timer changes are not, as they are not stored.
	Err error
	// Skipped is the message of the error a handler gave up on the event
	// with (urdr.Skip), or empty.
	Skipped string
	// Steps are the names of the steps (urdr.Step, urdr.StepResult) whose
	// functions the reaction ran, in order, also one whose function
	// failed. A step given as recorded (Recorded, RecordedResult) is not
	// among them, nor a call of a name whose function already ran in the
	// reaction without an error; a call after one that failed runs the
	// function again, and is listed again.
	Steps  []string
	sent   []sentCommand
	timers map[string]store.TimerChange
}

// React runs the group or reactor handlers of the stream's events on the event,
// as Run would, without a database, in the test's context. Only what a
// reaction does through the reaction is intercepted: the commands it sends
// (Command.Send) are recorded instead of run, and accepted unless they could
// not run (a stream id missing, which Send returns as its error), are denied
// by WithAuthorization, or Rejecting says otherwise; Send's result for
// an accepted command names the streams, with the ids WithNewID made, and its versions, position
// and state are zero. The timers it sets or cancels (Command.Schedule and
// Cancel) are recorded. Read them with Sent, Scheduled and Canceled. Its
// steps (urdr.Step, urdr.StepResult) run their functions, and nothing is
// recorded: Reacted.Steps names the ones that ran. Recorded and
// RecordedResult give a step as recorded already, as it is when the
// reaction runs again for the event, so that its function does not run. A
// handler that reaches the App's store another way (Execute, a stream's
// History or StateAt, ScheduleAt) needs an App with a store. For the state,
// register it with urdr.ReactWithState and pass WithHistory.
//
// The event's Type is the stream's; its ID, Version, Position and
// Metadata are as given, as the handlers see them: Position derives the
// ids of the commands sent, Metadata.RunID and Version the idempotency
// keys, and Metadata.Actor is the actor the reaction acts as
// (urdr.ActorFrom). An Action's Effect and ItemEffect panic without a
// Position. React fails the test when the reactor has no handler
// for the stream's events. Observe handlers receive the position as supplied.
func React[S urdr.State[S, E], E proto.Message](t testing.TB, r urdr.ReactionTarget, stream *urdr.Stream[S, E], e urdr.Envelope[E], opts ...ReactOption) Reacted {
	t.Helper()
	o := &reactSettings{steps: make(map[string]store.Step)}
	for _, opt := range opts {
		opt(o)
	}
	data, err := proto.Marshal(e.Event)
	if err != nil {
		t.Fatalf("encoding the event: %v", err)
	}
	history := make([][]byte, len(o.history))
	for i, m := range o.history {
		earlier, ok := m.(E)
		if !ok {
			t.Fatalf("the history of a %s stream has a %s", (*new(E)).ProtoReflect().Descriptor().FullName(), m.ProtoReflect().Descriptor().FullName())
		}
		if err := check([]E{earlier}); err != nil {
			t.Fatalf("the history's event %d: %v", i+1, err)
		}
		if history[i], err = proto.Marshal(earlier); err != nil {
			t.Fatalf("encoding the history: %v", err)
		}
	}
	m := e.Metadata
	effects := &reactionEffects{rejections: o.rejections, history: history}
	res, err := engine.Runner(r)(t.Context(), stream, store.Record{
		Source: "urdrtest", Stream: store.StreamRef{ID: e.ID}, Version: e.Version, RemotePosition: e.Position, RecordedAt: e.RecordedAt, Data: data,
		Metadata: store.Metadata{Command: m.Command, RunID: m.RunID, CausedBy: m.CausedBy, CorrelationID: m.CorrelationID, Actor: m.Actor},
	}, effects, o.steps)
	if errors.Is(err, engine.ErrNoHandler) {
		t.Fatal(err)
	}
	return Reacted{t: t, Err: err, Skipped: res.Skipped, Steps: effects.steps, sent: effects.sent, timers: res.Timers}
}

type sentCommand struct {
	command string
	data    []byte
}

type reactionEffects struct {
	rejections map[string]connect.Code
	sent       []sentCommand
	history    [][]byte
	mu         sync.Mutex
	steps      []string
}

func (e *reactionEffects) History() [][]byte { return e.history }

func (e *reactionEffects) Send(command string, message proto.Message, refs []store.StreamRef, newID [2]func() string, authorize func() error) error {
	for i, ref := range refs {
		if ref.ID == "" && newID[i] != nil {
			refs[i].ID = newID[i]()
		}
	}
	data, err := proto.Marshal(message)
	if err != nil {
		return err
	}
	e.sent = append(e.sent, sentCommand{command, data})
	for _, ref := range refs {
		if ref.ID == "" {
			return connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type)
		}
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	if err := authorize(); err != nil {
		if ce := engine.Rejection(err); engine.IsDecision(ce.Code()) {
			return recordedAs(command, ce)
		}
		return err
	}
	if code, ok := e.rejections[command]; ok {
		return recordedAs(command, connect.NewError(code, command+" rejected by the test"))
	}
	return nil
}

// recordedAs is a command's rejection as if the Cell had recorded it.
func recordedAs(command string, err *connect.Error) error {
	return decision.Recorded(err, v.Decision_builder{Operation: command, Outcome: v.Decision_OUTCOME_REJECTED}.Build())
}

func (e *reactionEffects) StartStep(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.steps = append(e.steps, name)
}

func (*reactionEffects) RecordStep(_ context.Context, st store.Step) (store.Step, error) {
	return st, nil
}

// ReactOption configures React.
type ReactOption func(*reactSettings)

type reactSettings struct {
	// rejections are the codes the commands sent are rejected with, by
	// their message's full name.
	rejections map[string]connect.Code
	// steps are the steps recorded for the event, by name.
	steps map[string]store.Step
	// history are the stream's events before the one reacted to.
	history []proto.Message
}

// WithHistory gives the events of the stream before the one reacted to, oldest
// first. A handler of urdr.ReactWithState or ReactToWithState gets the state
// they build with that event. Without it, that event is the stream's first.
// They change neither the event's Version nor what StateAt reads.
func WithHistory[E proto.Message](events ...E) ReactOption {
	return func(o *reactSettings) {
		for _, e := range events {
			o.history = append(o.history, e)
		}
	}
}

// Recorded gives the step with the name as recorded for the event, as it
// is when the reaction runs again after the step was done: urdr.Step
// returns nil without running its function. The reaction fails when it
// calls the step with urdr.StepResult, as it does on a step recorded with
// another result.
func Recorded(name string) ReactOption {
	return func(o *reactSettings) { o.record(name, store.Step{}) }
}

// RecordedResult is Recorded for a step with a result: urdr.StepResult
// returns the result without running its function. It panics for a
// result that cannot be encoded.
func RecordedResult[T proto.Message](name string, result T) ReactOption {
	data, err := proto.Marshal(result)
	if err != nil {
		panic(fmt.Sprintf("urdrtest: RecordedResult(%q): %v", name, err))
	}
	return func(o *reactSettings) { o.record(name, store.Step{Type: string(messageName[T]()), Data: data}) }
}

// record gives a step as recorded.
func (o *reactSettings) record(name string, st store.Step) {
	st.Name = name
	o.steps[name] = st
}

// Rejecting makes the commands of type C that a reaction React runs sends
// rejected with the code, as a command handler rejecting them would: Send
// returns the rejection. It panics for a code that is not a decision
// (Internal, Unknown, Aborted, Unavailable, Canceled, DeadlineExceeded),
// which Send returns as an error for the reaction to be retried.
func Rejecting[C proto.Message](code connect.Code) ReactOption {
	if !engine.IsDecision(code) {
		panic(fmt.Sprintf("urdrtest: Rejecting(%v): a command is rejected with a decision's code", code))
	}
	return func(o *reactSettings) {
		if o.rejections == nil {
			o.rejections = map[string]connect.Code{}
		}
		o.rejections[string(messageName[C]())] = code
	}
}

// Sent returns the commands of type C the reaction sent, in order.
func Sent[C proto.Message](r Reacted) []C {
	r.t.Helper()
	var sent []C
	for _, s := range r.sent {
		if s.command == string(messageName[C]()) {
			sent = append(sent, decode[C](r.t, s.data))
		}
	}
	return sent
}

// Scheduled returns the command of type C that the reaction set its timer
// id to send, and when; ok is false when the reaction did not set that
// timer (or canceled it).
func Scheduled[C proto.Message](r Reacted, id string) (cmd C, at time.Time, ok bool) {
	r.t.Helper()
	tm, ok := r.timer(string(messageName[C]()), id)
	if !ok || tm == nil {
		return cmd, at, false
	}
	return decode[C](r.t, tm.Data), tm.Due, true
}

// Canceled reports whether the reaction canceled its timer id of the
// command type C.
func Canceled[C proto.Message](r Reacted, id string) bool {
	tm, ok := r.timer(string(messageName[C]()), id)
	return ok && tm == nil
}

func (r Reacted) timer(command, id string) (*store.Scheduled, bool) {
	for name, change := range r.timers {
		_, cmd, key, ok := store.ParseTimer(name)
		if ok && cmd == command && key == id {
			return change.Schedule, true
		}
	}
	return nil, false
}

// ThenSent fails the test unless the reaction succeeded and sent exactly
// the commands of type C (compared as protobuf messages), in order.
func ThenSent[C proto.Message](r Reacted, want ...C) Reacted {
	r.t.Helper()
	if r.Err != nil {
		r.t.Errorf("the reaction failed: %v", r.Err)
		return r
	}
	if diff := diffEvents(Sent[C](r), want); diff != "" {
		r.t.Errorf("sent %s (-got +want):\n%s", messageName[C](), diff)
	}
	return r
}

func messageName[C proto.Message]() protoreflect.FullName {
	var zero C
	return zero.ProtoReflect().Descriptor().FullName()
}

func decode[C proto.Message](t testing.TB, data []byte) C {
	t.Helper()
	var zero C
	m := zero.ProtoReflect().Type().New().Interface().(C)
	if err := proto.Unmarshal(data, m); err != nil {
		t.Fatalf("decoding %s: %v", messageName[C](), err)
	}
	return m
}
