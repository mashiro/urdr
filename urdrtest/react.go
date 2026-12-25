package urdrtest

import (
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

// Reacted is what a View or an Action did reacting to one event (React).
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
	timers []engine.TimerChange
}

// React runs the handlers that a View or an Action has for the stream's events
// on the event, as Run would, without a database, in the test's context. Only
// what a handler does with its ActionContext is intercepted:
//
//   - Commands (Command.Send, SendItem, SendAccepted) are recorded instead of
//     run. They are accepted unless they could not run (a stream id missing,
//     which Send returns as its error), are denied by WithAuthorization, or
//     Rejecting says otherwise. Send's result for an accepted command names the
//     streams, with the ids WithNewID made. Its versions, position and state are
//     zero.
//   - Timers (Command.Schedule and Cancel) are recorded.
//   - Steps (urdr.Step, urdr.StepResult) run their functions. Reacted.Steps
//     names the ones that ran. Recorded and RecordedResult give a step as
//     recorded already, as it is when the event is handled again.
//   - Remote commands (RemoteCommand.Send) go to their destination without a
//     record in the Cell. Give the test a fake CommandServiceClient.
//
// Read the commands and timers with Sent, Scheduled and Canceled. A handler
// that reaches the App's store another way (Execute, a stream's History or
// StateAt, ScheduleAt) needs an App with a store. For the state, register it
// with urdr.OnWithState and pass WithHistory. The function of urdr.OnSend is
// not supported, as fixed sends need a Cell.
//
// The event's Type is the stream's. Its ID, Version, Position and Metadata are
// as given. Position is required for a send, a timer or an effect key, which
// derive from it, and Metadata.Actor is who the handler acts as
// (urdr.ActorFrom). React fails the test when nothing handles the stream's
// events.
func React[S urdr.State[S, E], E proto.Message](t testing.TB, r urdr.ReactionTarget, stream *urdr.Stream[S, E], e urdr.Envelope[E], opts ...ReactOption) Reacted {
	t.Helper()
	o := &reactSettings{steps: map[stepID]stepValue{}}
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
	effects := &reactionEffects{rejections: o.rejections, history: history, recorded: o.steps}
	res, err := engine.Runner(r)(t.Context(), stream, store.Record{
		Source: "urdrtest", Stream: store.StreamRef{ID: e.ID}, Version: e.Version, Position: e.Position, RecordedAt: e.RecordedAt, Data: data,
		Metadata: store.Metadata{Command: m.Command, RunID: m.RunID, CausedBy: m.CausedBy, CorrelationID: m.CorrelationID, Actor: m.Actor},
	}, effects)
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
	recorded   map[stepID]stepValue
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
	e.mu.Lock()
	e.sent = append(e.sent, sentCommand{command, data})
	e.mu.Unlock()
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

// Step runs a step unless the test recorded it, or it ran in this reaction.
func (e *reactionEffects) Step(processingID, name string, item *string, typ string, run func() ([]byte, error)) ([]byte, error) {
	key := stepID{name: name}
	if item != nil {
		key.item, key.hasItem = *item, true
	}
	e.mu.Lock()
	recorded, ok := e.recorded[key] // By the test, for any handler.
	key.processingID = processingID
	if !ok {
		recorded, ok = e.recorded[key]
	}
	if !ok {
		e.steps = append(e.steps, name)
	}
	e.mu.Unlock()
	if ok {
		if recorded.typ != typ {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "the step %q was recorded with a result of type %q, not %q", name, recorded.typ, typ)
		}
		return recorded.data, nil
	}
	data, err := run()
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.recorded == nil {
		e.recorded = map[stepID]stepValue{}
	}
	e.recorded[key] = stepValue{typ, data}
	return data, nil
}

// stepID tells the steps of an event apart. The processing ID is empty for one
// that the test recorded.
type stepID struct {
	processingID, name, item string
	hasItem                  bool
}

// stepValue is the result of a step, without a type for urdr.Step.
type stepValue struct {
	typ  string
	data []byte
}

// ReactOption configures React.
type ReactOption func(*reactSettings)

type reactSettings struct {
	// rejections are the codes the commands sent are rejected with, by
	// their message's full name.
	rejections map[string]connect.Code
	// steps are the steps recorded for the event.
	steps map[stepID]stepValue
	// history are the stream's events before the one reacted to.
	history []proto.Message
}

// WithHistory gives the events of the stream before the one reacted to, oldest
// first. A handler of urdr.OnWithState gets the state
// they build with that event. Without it, that event is the stream's first.
// They change neither the event's Version nor what StateAt reads.
func WithHistory[E proto.Message](events ...E) ReactOption {
	return func(o *reactSettings) {
		for _, e := range events {
			o.history = append(o.history, e)
		}
	}
}

// Recorded gives the step with the name as recorded for the event, in every
// handler that has it, as it is when a handler runs again after the step was
// done: urdr.Step returns nil without running its function. It is a step
// without urdr.WithStepItem. The step fails when the handler
// calls the step with urdr.StepResult, as it does on a step recorded with
// another result.
func Recorded(name string) ReactOption {
	return func(o *reactSettings) { o.steps[stepID{name: name}] = stepValue{} }
}

// RecordedResult is Recorded for a step with a result: urdr.StepResult
// returns the result without running its function. It panics for a
// result that cannot be encoded.
func RecordedResult[T proto.Message](name string, result T) ReactOption {
	data, err := proto.Marshal(result)
	if err != nil {
		panic(fmt.Sprintf("urdrtest: RecordedResult(%q): %v", name, err))
	}
	return func(o *reactSettings) { o.steps[stepID{name: name}] = stepValue{string(messageName[T]()), data} }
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
	return decode[C](r.t, tm.GetRequest()), tm.GetDue().AsTime(), true
}

// Canceled reports whether the reaction canceled its timer id of the
// command type C.
func Canceled[C proto.Message](r Reacted, id string) bool {
	tm, ok := r.timer(string(messageName[C]()), id)
	return ok && tm == nil
}

func (r Reacted) timer(command, id string) (*v.ScheduledRequest, bool) {
	for _, change := range r.timers {
		if change.Timer.Command == command && change.Timer.ID == id {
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
