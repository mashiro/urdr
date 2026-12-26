package urdr

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
)

// StepOption identifies a result within an Action handler.
type StepOption func(*stepOptions)

type stepOptions struct{ item *string }

// WithStepItem identifies an item in the event. Even an empty item is
// distinct from a step without this option.
func WithStepItem(item string) StepOption {
	return func(o *stepOptions) { o.item = &item }
}

// Step records a successful call for retries of this processing ID
// and event. The call can run more than once before a result commits.
// Use the handler context and wait for every step before returning. A step that
// is already running fails with Aborted, and its function runs no other step.
func Step(ctx context.Context, a ActionContext, name string, fn func(context.Context) error, opts ...StepOption) error {
	_, err := actionStep(ctx, a, name, "", func(ctx context.Context) ([]byte, error) { return []byte{}, fn(ctx) }, opts)
	return err
}

// StepResult returns the first committed choice, even if a concurrent
// worker computed a different value. Use that result to choose later sends.
// A nil result records an empty message.
//
// The type of T is stored with the result, so keep it for good and convert in the
// handler. A step that a release recorded with another type fails. The event then
// waits for a release that asks for the recorded one.
func StepResult[T proto.Message](ctx context.Context, a ActionContext, name string, fn func(context.Context) (T, error), opts ...StepOption) (T, error) {
	var zero T
	typ := zero.ProtoReflect().Type()
	data, err := actionStep(ctx, a, name, string(typ.Descriptor().FullName()), func(ctx context.Context) ([]byte, error) {
		result, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		if !result.ProtoReflect().IsValid() {
			return []byte{}, nil
		}
		return proto.Marshal(result)
	}, opts)
	if err != nil {
		return zero, err
	}
	result := typ.New().Interface().(T)
	if err := proto.Unmarshal(data, result); err != nil {
		return zero, connect.NewError(connect.CodeDataLoss, "invalid Action step result").WithCause(err)
	}
	return result, nil
}

func actionStep(ctx context.Context, a ActionContext, name, typ string, compute func(context.Context) ([]byte, error), opts []StepOption) (data []byte, err error) {
	if a.c != nil && a.c.effects != nil {
		return a.testStep(ctx, name, typ, compute, opts)
	}
	if a.sends == nil || ctx.Value(deliveryGrantKey{}) != a.sends.grant {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "a step needs its Action's delivery context")
	}
	if err := outsideSteps(ctx, "Step"); err != nil {
		return nil, err
	}
	var o stepOptions
	for _, opt := range opts {
		opt(&o)
	}
	g := a.sends.grant
	ctx, span := g.owner.app.telemetry.tracer.Start(ctx, "urdr.step "+g.subscriber, trace.WithAttributes(
		attribute.String("urdr.reactor", g.subscriber), attribute.String("urdr.processing_id", a.processingID), attribute.String("urdr.step", name)))
	defer func() {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}()
	step := v.ActionStep_builder{Position: a.position, ProcessingId: a.processingID, Name: a.names.effect(name), ResultType: typ}.Build()
	if o.item != nil {
		step.SetItem([]byte(*o.item))
	}
	r := v.RecordEffectRequest_builder{Subscriber: g.subscriber, SourceEpoch: g.epoch, Step: step}.Build()
	key := cellstate.ActionKey(r)
	if err := a.sends.begin(key); err != nil {
		return nil, err
	}
	defer func() { a.sends.finish(key, err) }()
	outcome := "replayed"
	for {
		r.SetGrantId(g.id())
		out, err := g.cell.RecordEffect(ctx, r)
		if cellstate.IsStepType(err) && step.GetName() != name {
			err = fmt.Errorf("the step %s: %w", a.names.both(step.GetName()), err)
		}
		if err != nil {
			return nil, undecided(err)
		}
		if out.HasStepValue() {
			span.SetAttributes(attribute.String("urdr.outcome", outcome))
			if g.owner != nil && g.owner.workLedger != nil {
				step.SetValue(out.GetStepValue())
				if err := g.owner.saveWork(ctx, key, step, nil); err != nil {
					return nil, err
				}
			}
			g.steps.Store(key, a.position)
			return out.GetStepValue(), nil
		}
		if step.HasValue() {
			return nil, connect.NewError(connect.CodeDataLoss, "the Cell did not confirm the Action step")
		}
		outcome = "ran"
		span.SetAttributes(attribute.String("urdr.outcome", outcome))
		value, err := compute(context.WithValue(ctx, stepKey{}, true))
		if err != nil {
			return nil, err
		}
		if value == nil {
			value = []byte{}
		}
		step.SetValue(value)
	}
}

// testStep runs a step in a test without a Cell (urdrtest.React).
func (a ActionContext) testStep(ctx context.Context, name, typ string, compute func(context.Context) ([]byte, error), opts []StepOption) (data []byte, err error) {
	if err := outsideSteps(ctx, "Step"); err != nil {
		return nil, err
	}
	var o stepOptions
	for _, opt := range opts {
		opt(&o)
	}
	if !cellatomic.ValidName(name) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid step name")
	}
	_ = a.names.effect(name) // It panics for the same names as a run with a Cell.
	key := "step/" + name
	if o.item != nil {
		key = fmt.Sprintf("step/%q/%q", name, *o.item)
	}
	if err := a.sends.begin(key); err != nil {
		return nil, err
	}
	defer func() { a.sends.finish(key, err) }()
	return a.c.effects.Step(a.processingID, name, o.item, typ, func() ([]byte, error) { return compute(context.WithValue(ctx, stepKey{}, true)) })
}

// stepKey is of the context that a step's function runs with.
type stepKey struct{}

// outsideSteps refuses a call in a step's function: a step that is not run
// again would issue none. The error is no decision, so the event is retried.
func outsideSteps(ctx context.Context, what string) error {
	if ctx.Value(stepKey{}) == nil {
		return nil
	}
	return connect.Errorf(connect.CodeFailedPrecondition, "urdr: %s was called in a step's function: a handler sends, schedules and runs its steps outside of a step", what)
}

// collect keeps steps of parked events and of the unacknowledged suffix.
// A late execution cannot recreate the result without its original grant.
func (g *deliveryGrant) collect(ctx context.Context, r *reactor) error {
	var problem error
	g.steps.Range(func(key, value any) bool {
		problem = r.collectActionStep(ctx, g.epoch, value.(string), key.(string))
		return problem == nil
	})
	return problem
}

// collectSkipped removes the steps of an event that a grant passed over. An
// earlier grant recorded them.
func (r *reactor) collectSkipped(ctx context.Context, pos string) error {
	c := r.app.cell
	j, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	for _, h := range r.contract.GetHandlers() {
		root := cellstate.ActionStepRoot(h.GetProcessingId()) + pos + "/"
		if err := cellstate.Walk(ctx, c, j, root, func(e *v.StateEntry) error {
			return r.collectActionStep(ctx, c.Epoch(), pos, e.GetKey())
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *reactor) collectActionStep(ctx context.Context, epoch, pos, key string) error {
	c, name := r.app.cell, r.name
	ack, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: pos}.Build())
	if err != nil || !ack.GetPassed() {
		return err
	}
	// A former owner can advance past an event after handing off
	// this processing ID. Only the current owner can confirm passage.
	control, err := c.GetState(ctx, v.GetStateRequest_builder{Keys: []string{cellstate.ContractKey(name)}}.Build())
	if err != nil {
		return err
	}
	if len(control.GetEntries()) != 1 {
		return cellstate.ContractDamaged(name)
	}
	stored := new(v.GroupContract)
	if proto.Unmarshal(control.GetEntries()[0].GetValue(), stored) != nil {
		return cellstate.ContractDamaged(name)
	}
	id, _ := r.contractID.Load().(string)
	if id == "" || cellstate.ContractID(stored) != id {
		return nil
	}
	j, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	err = cellstate.Apply(ctx, epochState{c, epoch}, j, cellstate.Delete(key, 1))
	if connect.CodeOf(err) == connect.CodeAborted {
		return nil
	}
	return err
}

// recoverActionSteps scans once per shard for results that a lost response to
// an Ack or a former owner has left. It runs when these groups start, and when
// one of them gets its processing IDs back. Others collect their own results.
func (a *App) recoverActionSteps(ctx context.Context, reactors ...*reactor) {
	owners := map[string]*reactor{}
	for _, r := range reactors {
		if r.contract == nil || r.contract.GetView() {
			continue
		}
		for _, h := range r.contract.GetHandlers() {
			owners[cellstate.ActionStepRoot(h.GetProcessingId())] = r
		}
	}
	if len(owners) == 0 {
		return
	}
	c := a.cell
	for j := range c.Shards() {
		err := cellstate.Walk(ctx, c, j, cellstate.ActionStepPrefix, func(e *v.StateEntry) error {
			key := e.GetKey()
			pos := cellstate.StepPosition(key)
			if pos == "" {
				return connect.NewError(connect.CodeDataLoss, "invalid Action step key")
			}
			root, _, ok := strings.Cut(key, "/"+pos+"/")
			if r := owners[root+"/"]; ok && r != nil {
				return r.collectActionStep(ctx, c.Epoch(), pos, key)
			}
			return nil
		})
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: recovering Action steps", "shard", j, "err", err)
		}
	}
}
