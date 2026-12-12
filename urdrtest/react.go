package urdrtest

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/testreact"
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
	result testreact.Result
}

// React runs the reactor's handlers of the stream's events on the event,
// as Run would, without a database, in the test's context. Only what a
// reaction does through the reaction is intercepted: the commands it sends
// (Command.Send) are recorded instead of run, and accepted unless running
// them would reject them before deciding (a stream id missing, a denial
// by WithAuthorization) or Rejecting says otherwise; Send's result for
// an accepted command names the streams, with the ids WithNewID made, and its versions, position
// and state are zero. The timers it sets or cancels (Command.Schedule and
// Cancel) are recorded. Read them with Sent, Scheduled and Canceled. Its
// steps (urdr.Step, urdr.StepResult) run their functions, and nothing is
// recorded: Reacted.Steps names the ones that ran. Recorded and
// RecordedResult give a step as recorded already, as it is when the
// reaction runs again for the event, so that its function does not run. A
// handler that reaches the App's store another way (Execute, a stream's
// History or StateAt, ScheduleAt) needs an App with a store.
//
// The event's Type is the stream's; its ID, Version, Position and
// Metadata are as given, as the handlers see them: Position derives the
// ids of the commands sent, Metadata.RunID and Version the idempotency
// keys, and Metadata.Actor is the actor the reaction acts as
// (urdr.ActorFrom). React fails the test when the reactor has no handler
// for the stream's events. Observe handlers receive a position scoped to
// the synthetic source "urdrtest" when the envelope has a key.
func React[S urdr.State[S, E], E proto.Message](t testing.TB, r *urdr.Reactor, stream *urdr.Stream[S, E], e urdr.Envelope[E], opts ...ReactOption) Reacted {
	t.Helper()
	o := &reactSettings{}
	for _, opt := range opts {
		opt(o)
	}
	data, err := proto.Marshal(e.Event)
	if err != nil {
		t.Fatalf("encoding the event: %v", err)
	}
	m := e.Metadata
	res := testreact.React(t.Context(), r, stream, store.Record{
		Source: "urdrtest", Stream: store.StreamRef{ID: e.ID}, Version: e.Version, Shard: e.Key().Shard, Seq: e.Key().Seq, RecordedAt: e.RecordedAt, Data: data,
		Metadata: store.Metadata{Command: m.Command, RunID: m.RunID, CausedBy: m.CausedBy, CorrelationID: m.CorrelationID, Actor: m.Actor},
	}, testreact.Given{Rejections: o.rejections, Steps: o.steps})
	if errors.Is(res.Err, testreact.ErrNoHandler) {
		t.Fatal(res.Err)
	}
	return Reacted{t: t, Err: res.Err, Skipped: res.Skipped, Steps: res.Steps, result: res}
}

// ReactOption configures React.
type ReactOption func(*reactSettings)

type reactSettings struct {
	// rejections are the codes the commands sent are rejected with, by
	// their message's full name.
	rejections map[string]connect.Code
	// steps are the steps recorded for the event, by name.
	steps map[string]testreact.Step
}

// Recorded gives the step with the name as recorded for the event, as it
// is when the reaction runs again after the step was done: urdr.Step
// returns nil without running its function. The reaction fails when it
// calls the step with urdr.StepResult, as it does on a step recorded with
// another result.
func Recorded(name string) ReactOption {
	return func(o *reactSettings) { o.record(name, testreact.Step{}) }
}

// RecordedResult is Recorded for a step with a result: urdr.StepResult
// returns the result without running its function. It panics for a
// result that cannot be encoded.
func RecordedResult[T proto.Message](name string, result T) ReactOption {
	data, err := proto.Marshal(result)
	if err != nil {
		panic(fmt.Sprintf("urdrtest: RecordedResult(%q): %v", name, err))
	}
	return func(o *reactSettings) { o.record(name, testreact.Step{Type: string(messageName[T]()), Data: data}) }
}

// record gives a step as recorded.
func (o *reactSettings) record(name string, st testreact.Step) {
	if o.steps == nil {
		o.steps = map[string]testreact.Step{}
	}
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
	for _, s := range r.result.Sent {
		if s.Command == string(messageName[C]()) {
			sent = append(sent, decode[C](r.t, s.Data))
		}
	}
	return sent
}

// Scheduled returns the command of type C that the reaction set its timer
// id to send, and when; ok is false when the reaction did not set that
// timer (or canceled it).
func Scheduled[C proto.Message](r Reacted, id string) (cmd C, at time.Time, ok bool) {
	r.t.Helper()
	for _, tm := range r.result.Timers {
		if tm.Command == string(messageName[C]()) && tm.ID == id && !tm.Canceled {
			return decode[C](r.t, tm.Data), tm.Due, true
		}
	}
	return cmd, at, false
}

// Canceled reports whether the reaction canceled its timer id of the
// command type C.
func Canceled[C proto.Message](r Reacted, id string) bool {
	for _, tm := range r.result.Timers {
		if tm.Command == string(messageName[C]()) && tm.ID == id {
			return tm.Canceled
		}
	}
	return false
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
