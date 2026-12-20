package urdr

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// Step runs fn as a step of the reaction: a side effect that is not done
// again once it is done. The first time the reaction calls the step for
// its event, fn runs, and when it returns no error that is recorded in the
// database at once, in a write of its own. When the reaction runs again
// for the event (a retry after something later in it failed, a process
// that stopped before the reactor's position was recorded, a Retry of an
// event the reactor gave up on, another process taking the reactor
// over), Step does not call fn and returns nil. An error from fn is
// returned as it is, with nothing recorded, for the reaction to return.
//
// A step is recorded under the reactor's name, whatever its partitions,
// the event's position and its own name, which is the application's, not
// empty and of at most 500 characters (InvalidArgument otherwise, before
// fn runs). Once a call's fn has succeeded, another call with the name in
// the same reaction returns as that one did without running fn, so a loop
// names its steps ("ship/"+id); a call made while fn runs in another
// waits for it (or for ctx to end), and runs fn itself when that one
// failed, also when its fn succeeded and the step's write failed. A step
// called with its own name inside its fn is FailedPrecondition, since it
// would wait for itself. The steps of an event are forgotten in the transaction that
// records the reactor's position past it once a reaction to it that
// called a step has succeeded; a reaction that calls none (a version of
// the application whose handler no longer calls them) leaves those
// recorded before, until the stream is deleted or the rows are deleted
// by hand. Those of an event the reaction gave up on (Skip, SkipFailed,
// WithGiveUpAfter) stay until a Retry of it succeeds.
//
// A step is still done at least once: a process that stops after fn's
// effect and before the step is recorded does it again, as does one whose
// write of it fails, and two processes that react to the event at once
// (a lease lost, OPERATIONS.md §3) may both run fn, of which the first
// one's step is recorded. Envelope.IdempotencyKey makes the effect itself
// safe to repeat. The write is made even when ctx has ended, as the
// process stops: the effect is done.
//
// fn's context is ctx inside the step's span. The reaction sends,
// schedules and cancels its commands outside fn (Send, Schedule and
// Cancel fail with fn's context): their ids count the commands the
// reaction issues, and a step that is not run again would issue none. A
// reaction may run steps at the same time, from goroutines it waits for.
// The steps recorded for the event come with the events the reactor's
// round reads: a step that runs is one write, and one that is replayed
// costs no statement. A step another process records after the round read
// is not seen, and fn runs again here; the step recorded first stays, and
// both calls return it. Two processes react to one event only while a
// lease changes hands.
func Step(ctx context.Context, c Cause, name string, fn func(context.Context) error) error {
	_, _, err := reactionOf(c).step(ctx, name, "", false, func(ctx context.Context) ([]byte, error) { return nil, fn(ctx) })
	return err
}

// StepResult is Step for a side effect with a result, a message, which
// is recorded with the step in binary protobuf: the first time it returns
// what fn returned, and when the reaction runs again for the event, the
// result recorded, without calling fn. A nil result is recorded, and
// returned, as an empty message.
//
// The result is recorded with its message's full name. When the step is
// recorded with another (the type changed between two versions of the
// application, or the name is one of a Step), or the result cannot be
// decoded, StepResult returns an error and does not run fn: the effect is
// done, and the reaction fails until the step can be read, or the event
// is skipped. Step fails likewise on a step recorded with a result.
func StepResult[T proto.Message](ctx context.Context, c Cause, name string, fn func(context.Context) (T, error)) (T, error) {
	return stepResult(ctx, c, name, false, fn)
}

// stepResult is StepResult, for a late step when late is true (cause.step).
func stepResult[T proto.Message](ctx context.Context, c Cause, name string, late bool, fn func(context.Context) (T, error)) (T, error) {
	var zero, result T
	typ := zero.ProtoReflect().Descriptor().FullName()
	empty := func() T { return zero.ProtoReflect().Type().New().Interface().(T) }
	data, own, err := reactionOf(c).step(ctx, name, string(typ), late, func(ctx context.Context) ([]byte, error) {
		var err error
		if result, err = fn(ctx); err != nil {
			return nil, err
		}
		if !result.ProtoReflect().IsValid() {
			result = empty()
		}
		return proto.Marshal(result)
	})
	if err != nil {
		return zero, err
	}
	if own {
		return result, nil
	}
	result = empty()
	if err := proto.Unmarshal(data, result); err != nil {
		return zero, fmt.Errorf("step %q: decoding the %s recorded: %w", name, typ, err)
	}
	return result, nil
}

// stepKey is the context key of the mark a step's function runs with:
// its stepScope.
type stepKey struct{}

// stepScope is a step whose function runs, in the reaction c, and the
// step around it, when it runs in another step's function.
type stepScope struct {
	c     *cause
	name  string
	outer *stepScope
}

// within reports whether ctx is that of the function of the reaction's
// step with the name, or of a step inside it.
func (c *cause) within(ctx context.Context, name string) bool {
	s, _ := ctx.Value(stepKey{}).(*stepScope)
	for ; s != nil; s = s.outer {
		if s.c == c && s.name == name {
			return true
		}
	}
	return false
}

// outsideSteps returns an error when ctx is one a step's function runs
// with: what (Send, Schedule or Cancel) is the reaction's, not a step's.
// It is FailedPrecondition, which a reaction's error is not a decision
// for: the reaction fails, and is retried.
func outsideSteps(ctx context.Context, what string) error {
	if ctx.Value(stepKey{}) == nil {
		return nil
	}
	return connect.Errorf(connect.CodeFailedPrecondition, "urdr: %s was called in a step's function: a reaction sends, schedules and cancels its commands outside its steps, "+
		"since a step that is not run again would issue none", what)
}

// step runs one step of the reaction, in a span of its own: it returns
// the result recorded under the name when there is one, and otherwise
// runs fn and records what it returns with typ, the full name of the
// result's message (empty for none). own reports whether the result
// returned is the one fn returned in this call.
//
// A late step is one whose function may run again at no cost once the
// reaction has finished, a remote command's request and its response: it
// is not written when it is done, but kept for the reaction, and recorded
// when the reaction does not finish (keep).
func (c *cause) step(ctx context.Context, name, typ string, late bool, fn func(context.Context) ([]byte, error)) (data []byte, own bool, err error) {
	if name == "" {
		return nil, false, connect.NewError(connect.CodeInvalidArgument, "a step needs a name")
	}
	if utf8.RuneCountInString(name) > store.MaxStepName {
		return nil, false, connect.Errorf(connect.CodeInvalidArgument, "a step's name has at most %d characters", store.MaxStepName)
	}
	if c.within(ctx, name) {
		return nil, false, connect.Errorf(connect.CodeFailedPrecondition, "urdr: step %q was called in its own function, where it would wait for itself", name)
	}
	ctx, span := c.app.telemetry.tracer.Start(ctx, "urdr.step "+c.reactor, trace.WithAttributes(
		attribute.String("urdr.reactor", c.reactor), attribute.String("urdr.step", name)))
	defer func() {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}()
	st, ok, err := c.claim(ctx, name)
	if err != nil {
		return nil, false, err
	}
	span.SetAttributes(attribute.String("urdr.outcome", stepOutcome(ok)))
	if !ok {
		if data, st, err = c.run(ctx, name, typ, late, fn); err != nil {
			return nil, false, err
		}
		// Unless another process recorded the step first.
		own = st.Type == typ && bytes.Equal(st.Data, data)
	}
	if st.Type != typ {
		return nil, false, fmt.Errorf("step %q is recorded with %s, not %s", name, resultName(st.Type), resultName(typ))
	}
	return st.Data, own, nil
}

// stepOutcome names what a step did, for its span: it ran its function,
// or replayed the result recorded.
func stepOutcome(recorded bool) string {
	if recorded {
		return "replayed"
	}
	return "ran"
}

// resultName names a step's result for an error, from its message's full
// name.
func resultName(typ string) string {
	if typ == "" {
		return "no result"
	}
	return "a " + typ
}

// claim returns the step recorded under the name for the reaction's
// event, or, when there is none, claims the name for the call, which then
// runs the step (run). A call of a name another call has claimed waits
// until that one is done, or ctx ends, and then looks again: it finds the
// step recorded, or, when the other one failed, claims the name itself.
// The event's steps are those its round read; the first call of a
// reaction that was given none (a retry of a skipped event) reads them
// from the database, once for the reaction; a test's are the ones it gave.
func (c *cause) claim(ctx context.Context, name string) (store.Step, bool, error) {
	for {
		c.stepMu.Lock()
		if c.steps == nil {
			steps := map[string]store.Step{}
			if c.test != nil {
				for name, st := range c.test.recorded {
					steps[name] = store.Step{Reactor: c.reactor, Key: c.key, Name: name, Type: st.Type, Data: st.Data}
				}
			} else {
				recorded, err := c.readSteps(ctx)
				if err != nil {
					c.stepMu.Unlock()
					return store.Step{}, false, err
				}
				for _, st := range recorded {
					steps[st.Name] = st
				}
			}
			c.steps, c.running, c.written = steps, map[string]chan struct{}{}, len(steps) > 0
		}
		if st, ok := c.steps[name]; ok {
			c.stepMu.Unlock()
			return st, true, nil
		}
		running, ok := c.running[name]
		if !ok {
			c.running[name] = make(chan struct{})
			c.stepMu.Unlock()
			return store.Step{}, false, nil
		}
		c.stepMu.Unlock()
		select {
		case <-running:
		case <-ctx.Done():
			return store.Step{}, false, ctx.Err()
		}
	}
}

// run runs the function of a step whose name the call claimed, records
// what it returns with typ, and returns that and the step recorded:
// another process's when it recorded the step first. Done, whether it
// failed or not, it lets the calls that wait for the name go on.
func (c *cause) run(ctx context.Context, name, typ string, late bool, fn func(context.Context) ([]byte, error)) (data []byte, st store.Step, err error) {
	recorded := false
	defer func() {
		c.stepMu.Lock()
		defer c.stepMu.Unlock()
		if recorded {
			c.steps[name] = st
			if late {
				c.late = append(c.late, st)
			}
		}
		close(c.running[name])
		delete(c.running, name)
	}()
	if c.test != nil {
		c.test.run(name)
	}
	outer, _ := ctx.Value(stepKey{}).(*stepScope)
	if data, err = fn(context.WithValue(ctx, stepKey{}, &stepScope{c: c, name: name, outer: outer})); err != nil {
		return nil, store.Step{}, err
	}
	st = store.Step{Reactor: c.reactor, Key: c.key, Name: name, Type: typ, Data: data}
	if !late {
		if st, err = c.record(ctx, st); err != nil {
			return nil, store.Step{}, err
		}
	}
	recorded = true
	return data, st, nil
}

// keep records the late steps of a reaction that does not finish: one that
// failed, or gave up on its event. A step that cannot be written is run
// again when the reaction is, which is what a late step allows, and so
// are those done after it, which are not written: a remote command's
// response is not recorded without its request.
func (c *cause) keep(ctx context.Context) {
	c.stepMu.Lock()
	late := c.late
	c.late = nil
	c.stepMu.Unlock()
	for _, st := range late {
		if _, err := c.record(ctx, st); err != nil {
			slog.WarnContext(ctx, "urdr: recording a step of a reaction that did not finish failed; the step and those after it run again", "reactor", c.reactor, "event_key", c.key, "step", st.Name, "err", err)
			return
		}
	}
}

// unlate forgets a late step that is not to be recorded: a remote
// command's request the destination did not take.
func (c *cause) unlate(name string) {
	c.stepMu.Lock()
	defer c.stepMu.Unlock()
	c.late = slices.DeleteFunc(c.late, func(st store.Step) bool { return st.Name == name })
}

// record records a step that ran, and returns the one recorded: another
// process's when it recorded the step first. It is written even when ctx
// has ended, within store.RecordTimeout: the step is done, and doing it
// again is what recording avoids. A test's step is only kept for the
// reaction.
func (c *cause) record(ctx context.Context, st store.Step) (store.Step, error) {
	if c.test != nil {
		return st, nil
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
	defer cancel()
	var err error
	if c.app.remote != nil {
		st, err = c.recordCellStep(rctx, st)
	} else {
		st, err = c.db.RecordStep(rctx, st)
	}
	if err == nil {
		c.stepMu.Lock()
		c.written = true
		c.stepMu.Unlock()
	}
	return st, err
}

// stepped reports whether steps are recorded for the reaction's event in
// the database, as far as the reaction knows: its round read some, or it
// recorded one. A late step that was not written is none.
func (c *cause) stepped() bool {
	c.stepMu.Lock()
	defer c.stepMu.Unlock()
	return c.written
}
