package urdr

import (
	"context"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
)

// ViewSwitch is an operation that makes another generation of a tracked View
// public. Complete or TrackedView.AbortSwitch ends it.
type ViewSwitch[Tx any] struct {
	to    *TrackedView[Tx]
	epoch string
	op    *v.ViewSwitch
}

// BeginSwitch starts to replace the View's public generation by t, in the same
// database. Let t catch up first, because the operation holds back work: until
// Complete or AbortSwitch, commands that store events for an Action with
// WithPublicView on this View fail with Unavailable. All other events stay open.
// Both generations stop at a common cut of the log, which is behind the last of
// the events that were closed.
//
// operationID names the switch for good. Calling again with it, from any process
// of the release, returns the same operation, also when it has ended. The Cell
// runs one operation at a time, together with those of BeginEmissionChange.
//
// The operation also waits for an Action that no release has any more, because
// nothing tells the Cell that it will not come back.
//
// To go back to the former generation, switch to it in the same way. Keep it
// running until then, and see Retire.
func (t *TrackedView[Tx]) BeginSwitch(ctx context.Context, operationID string) (*ViewSwitch[Tx], error) {
	return t.begin(ctx, operationID, false)
}

// BeginRebuild starts to replace a public generation whose tables or evidence
// are lost by t, which was built from the log anew. It does not wait for what
// needs the lost generation. Instead no Action with WithPublicView on this View
// runs until the end of the operation. Then they go on with the evidence of t,
// under the same processing IDs and effect keys.
//
// If such an Action has events left, t must have the same handlers, cases,
// revision and order as the lost generation, and start before these events.
// Otherwise Complete aborts the operation. The lost generation is retired.
//
// A generation from before a change of an upcaster gets no more events, so
// BeginSwitch cannot replace it, and BeginRebuild can. Its own upcaster does not
// have to be the same.
//
// BeginRebuild needs no TrackedView of the lost generation, which this App may
// be unable to register. Otherwise it is like BeginSwitch.
func (t *TrackedView[Tx]) BeginRebuild(ctx context.Context, operationID string) (*ViewSwitch[Tx], error) {
	return t.begin(ctx, operationID, true)
}

func (t *TrackedView[Tx]) begin(ctx context.Context, id string, rebuild bool) (_ *ViewSwitch[Tx], err error) {
	ctx, end := t.r.app.telemetry.start(ctx, "urdr.view_switch", attribute.String("urdr.operation", id), attribute.String("urdr.reactor", t.r.name))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	cell := t.r.app.cell
	if err := cell.Migrate(ctx); err != nil {
		return nil, err
	}
	if err := t.r.seed(ctx); err != nil {
		return nil, err
	}
	now, err := cell.ReadView(ctx, v.ReadViewRequest_builder{View: t.name, OperationId: id}.Build())
	if err != nil {
		return nil, err
	}
	from := now.GetState().GetServing()
	if now.HasOperation() {
		from = now.GetOperation().GetFrom()
	} else if from == t.r.name {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s is already the generation that the Cell serves", from)
	}
	// This database can know a later operation than a Cell that was restored.
	var known ViewAuthority
	if err := t.authority(ctx, func(a ViewAuthority) (ViewAuthority, bool) {
		known = a
		return a, false
	}); err != nil {
		return nil, err
	}
	out, err := cell.BeginViewSwitch(ctx, v.BeginViewSwitchRequest_builder{SourceEpoch: now.GetSourceEpoch(), OperationId: id, View: t.name,
		From: from, To: t.r.name, Rebuild: rebuild, AfterNumber: known.Switch.Number, Actor: ActorFrom(ctx)}.Build())
	if err != nil {
		return nil, err
	}
	return &ViewSwitch[Tx]{to: t, epoch: now.GetSourceEpoch(), op: out.GetOperation()}, nil
}

// Complete waits until both generations have applied everything up to the cut
// and the Actions with WithPublicView have handled all events that needed the
// former generation. Then it keeps both generations from writing, calls compare
// and makes the new one public. It returns nil at once when that happened before.
//
// Compare gets one snapshot of the application's database, in which both
// generations are at the same cut. Return an error if the new one is not what
// you expect: compare counts, keys and totals, and take into account what the
// new contract changes on purpose. After a rebuild only the new generation can
// be there. An error aborts the switch for good, and the former generation goes
// on. An erasure in the tables of the View meanwhile aborts it too. Compare runs
// again after a crash or when the database was away.
//
// Keep the workers of both generations and of the Actions running until it
// returns. When ctx ends first, the operation stays: call Complete again, from
// any process, or AbortSwitch. The error is like that of
// EmissionChange.Complete. Once the new generation is public, only Complete can
// end the operation. Queries can read it from then on.
func (s *ViewSwitch[Tx]) Complete(ctx context.Context, compare func(ctx context.Context, tx Tx) error) (err error) {
	if compare == nil {
		panic("urdr: ViewSwitch.Complete needs a function that compares the generations")
	}
	app := s.to.r.app
	ctx, end := app.telemetry.start(ctx, "urdr.view_complete", attribute.String("urdr.operation", s.op.GetId()), attribute.String("urdr.reactor", s.to.r.name))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	waitsFor := append([]string{s.op.GetTo(), s.op.GetFrom()}, s.op.GetDependents()...)
	if s.op.GetRebuild() {
		waitsFor = waitsFor[:1]
	}
	var wait changeWait
	for attempt := 1; ; attempt++ {
		switch s.op.GetStage() {
		case v.ViewSwitch_STAGE_ACTIVATED:
			return nil
		case v.ViewSwitch_STAGE_ABORTED:
			return connect.Errorf(connect.CodeFailedPrecondition, "the switch %q to %s was aborted: use another operation ID", s.op.GetId(), s.op.GetTo())
		case v.ViewSwitch_STAGE_UNSPECIFIED, v.ViewSwitch_STAGE_CLOSING, v.ViewSwitch_STAGE_CUT, v.ViewSwitch_STAGE_PREPARED:
		}
		err := s.advance(ctx, compare)
		if err == nil {
			attempt, wait = 0, changeWait{logged: wait.logged}
			continue
		}
		if s.op.GetStage() == v.ViewSwitch_STAGE_ABORTED {
			return err // It says why.
		}
		if ended := contextEnd(ctx, err); ended != nil {
			return wait.end(ended, false)
		}
		if code := connect.CodeOf(err); emission.IsChanged(err) || code != connect.CodeAborted && code != connect.CodeUnavailable && !emission.IsDraining(err) {
			return err
		}
		wait.observe(ctx, app, "a switch of a View waits for events before its cut", s.op.GetId(), waitsFor, err)
		if !remoteRetry(ctx, attempt) {
			return wait.end(ctx.Err(), true)
		}
		// Another process can have gone on, or a call whose answer got lost.
		now, err := app.cell.ReadView(ctx, v.ReadViewRequest_builder{View: s.to.name, OperationId: s.op.GetId()}.Build())
		if now.HasOperation() {
			s.op = now.GetOperation()
		}
		if ended := contextEnd(ctx, err); err != nil && ended != nil {
			return wait.end(ended, true)
		}
		if err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
			return err
		}
	}
}

func (s *ViewSwitch[Tx]) stage(ctx context.Context) *v.EmissionStage {
	return v.EmissionStage_builder{SourceEpoch: s.epoch, OperationId: s.op.GetId(), Number: s.op.GetNumber(), Actor: ActorFrom(ctx)}.Build()
}

// advance does the next step of the operation. After an error that says why the
// operation cannot go on, it is aborted.
func (s *ViewSwitch[Tx]) advance(ctx context.Context, compare func(context.Context, Tx) error) error {
	cell := s.to.r.app.cell
	switch s.op.GetStage() {
	case v.ViewSwitch_STAGE_UNSPECIFIED, v.ViewSwitch_STAGE_CLOSING:
		out, err := cell.BeginViewSwitch(ctx, v.BeginViewSwitchRequest_builder{SourceEpoch: s.epoch, OperationId: s.op.GetId(), View: s.op.GetView(),
			From: s.op.GetFrom(), To: s.op.GetTo(), Rebuild: s.op.GetRebuild(), Actor: ActorFrom(ctx)}.Build())
		if err == nil {
			s.op = out.GetOperation()
		}
		return err
	case v.ViewSwitch_STAGE_CUT:
		out, err := cell.PrepareViewSwitch(ctx, v.PrepareViewSwitchRequest_builder{Stage: s.stage(ctx)}.Build())
		if err == nil {
			s.op = out.GetOperation()
			return nil
		}
		if connect.CodeOf(err) == connect.CodeFailedPrecondition && !emission.IsDraining(err) && !emission.IsChanged(err) {
			return s.giveUp(ctx, err)
		}
		return err
	case v.ViewSwitch_STAGE_PREPARED:
	case v.ViewSwitch_STAGE_ACTIVATED, v.ViewSwitch_STAGE_ABORTED:
		return nil
	}
	published, why, err := s.publish(ctx, compare)
	if err != nil {
		return err
	}
	if !published {
		return s.giveUp(ctx, why)
	}
	out, err := cell.ActivateViewSwitch(ctx, v.ActivateViewSwitchRequest_builder{Stage: s.stage(ctx)}.Build())
	if err == nil {
		s.op = out.GetOperation()
	}
	return err
}

// giveUp aborts the operation and returns why. If that fails, the next attempt
// finds the same reason again, or the abort in the application's database. It
// returns nil if another process has completed the operation, because the reason
// can come from what followed.
func (s *ViewSwitch[Tx]) giveUp(ctx context.Context, why error) error {
	op, err := s.to.abort(ctx, s.epoch, s.op)
	if err != nil {
		now, unread := s.to.r.app.cell.ReadView(ctx, v.ReadViewRequest_builder{View: s.to.name, OperationId: s.op.GetId()}.Build())
		if unread != nil || now.GetOperation().GetStage() != v.ViewSwitch_STAGE_ACTIVATED {
			return err
		}
		s.op = now.GetOperation()
		return nil
	}
	s.op = op
	return why
}

// errAborted is why a switch does not go on, when the application's database
// says no more than that.
func (s *ViewSwitch[Tx]) errAborted() error {
	return connect.Errorf(connect.CodeFailedPrecondition, "the switch %q to %s was aborted in the application's database", s.op.GetId(), s.op.GetTo())
}

// publish decides the operation in the application's database, or finds out how
// it was decided. Nothing but a committed record of that database decides.
func (s *ViewSwitch[Tx]) publish(ctx context.Context, compare func(context.Context, Tx) error) (published bool, why, err error) {
	var stage ViewSwitchStage
	step := func(next func(ViewAuthority, *v.ViewSwitch) (ViewAuthority, error)) error {
		return s.to.authority(ctx, func(a ViewAuthority) (ViewAuthority, bool) {
			var after ViewAuthority
			after, why = next(a, s.op)
			stage = after.Switch.Stage
			return after, why == nil && after.Switch != a.Switch
		})
	}
	if err := step(ViewAuthority.freeze); err != nil || why != nil {
		return false, why, err
	}
	if stage == ViewFrozen {
		var different error
		err := s.to.db.Snapshot(ctx, func(tx Tx) error {
			if different = s.to.holds(ctx, tx, s.op.GetToGeneration()); different == nil {
				different = compare(ctx, tx)
			}
			return different
		})
		if err != nil {
			if different == nil || ctx.Err() != nil || connect.CodeOf(err) == connect.CodeUnavailable {
				return false, nil, s.to.errDecision(ctx, err)
			}
			return false, fmt.Errorf("the switch %q to %s was aborted, because the generations differ: %w", s.op.GetId(), s.op.GetTo(), different), nil
		}
		if err := step(ViewAuthority.publish); err != nil || why != nil {
			return false, why, err
		}
	}
	if stage == ViewAborted {
		why = s.errAborted()
	}
	return stage == ViewPublished, why, nil
}

// holds checks that the database has the generation that the Cell bound to the
// operation.
func (t *TrackedView[Tx]) holds(ctx context.Context, tx Tx, id string) error {
	e, err := t.db.Evidence(ctx, tx, t.own(), nil)
	if err != nil {
		return err
	}
	if err := t.accepts(e.Epoch); err != nil {
		return err
	}
	if e.Generation.ID != id {
		return connect.Errorf(connect.CodeFailedPrecondition, "the application's database does not hold %s as the Cell knows it", t.r.name)
	}
	return t.owns(e.Generation)
}

// follows compares an operation with the last one that the database knows. It
// reports false for one that comes after that.
func (a ViewAuthority) follows(op *v.ViewSwitch) (bool, error) {
	switch known := a.Switch; {
	case known.Number < op.GetNumber():
		return false, nil
	case known.Number > op.GetNumber() || known.Operation != op.GetId() || known.To != op.GetToGeneration():
		return false, connect.Errorf(connect.CodeFailedPrecondition, "the switch %q in the application's database is later than %q", known.Operation, op.GetId())
	}
	return true, nil
}

// freeze takes the authority to write from both generations. It changes nothing
// if the operation has done so or was decided.
func (a ViewAuthority) freeze(op *v.ViewSwitch) (ViewAuthority, error) {
	if known, err := a.follows(op); known || err != nil {
		return a, err
	}
	if err := a.replaceable(op); err != nil {
		return a, err
	}
	a.Switch = ViewSwitchRecord{Operation: op.GetId(), Number: op.GetNumber(), Stage: ViewFrozen, From: op.GetFromGeneration(), To: op.GetToGeneration(), Erasures: a.Erasures}
	return a, nil
}

// replaceable tells whether the operation still replaces what is public.
func (a ViewAuthority) replaceable(op *v.ViewSwitch) error {
	if slices.Contains(a.Retired, op.GetToGeneration()) {
		return connect.Errorf(connect.CodeFailedPrecondition, "%s is retired in the application's database", op.GetTo())
	}
	if !op.GetRebuild() && (a.Public == "" || a.Public != op.GetFromGeneration()) {
		return connect.Errorf(connect.CodeFailedPrecondition, "%s is not the public generation in the application's database, although the Cell serves it: use BeginRebuild", op.GetFrom())
	}
	return nil
}

// publish makes the new generation public if nothing changed since it was
// compared.
func (a ViewAuthority) publish(op *v.ViewSwitch) (ViewAuthority, error) {
	known, err := a.follows(op)
	if err != nil {
		return a, err
	}
	if !known {
		return a, connect.Errorf(connect.CodeFailedPrecondition, "the application's database lost the switch %q while it ran", op.GetId())
	}
	if a.Switch.Stage != ViewFrozen {
		return a, nil // Another process was first.
	}
	if err := a.replaceable(op); err != nil {
		return a, err
	}
	if a.Erasures != a.Switch.Erasures {
		return a, connect.Errorf(connect.CodeFailedPrecondition, "something was erased from the tables of the View while the switch %q compared them", op.GetId())
	}
	a.Public, a.Switch.Stage = op.GetToGeneration(), ViewPublished
	if lost := op.GetFromGeneration(); op.GetRebuild() && lost != "" && !slices.Contains(a.Retired, lost) {
		a.Retired = append(slices.Clone(a.Retired), lost)
	}
	return a, nil
}

// abort rules out that the operation is ever published.
func (a ViewAuthority) abort(op *v.ViewSwitch) (ViewAuthority, error) {
	known, err := a.follows(op)
	if err != nil {
		return a, nil // A later operation has already ruled it out.
	}
	if known && a.Switch.Stage == ViewPublished {
		return a, connect.Errorf(connect.CodeFailedPrecondition, "the switch %q has made %s public: call Complete", op.GetId(), op.GetTo())
	}
	a.Switch = ViewSwitchRecord{Operation: op.GetId(), Number: op.GetNumber(), Stage: ViewAborted, From: op.GetFromGeneration(), To: op.GetToGeneration(), Erasures: a.Erasures}
	return a, nil
}

// authority changes the View's authority in one transaction if change says so.
// Change can run again.
func (t *TrackedView[Tx]) authority(ctx context.Context, change func(ViewAuthority) (ViewAuthority, bool)) error {
	if err := t.db.Transact(ctx, func(tx Tx) error {
		a, err := t.db.Lock(ctx, tx, t.name)
		if err != nil {
			return err
		}
		if a, changed := change(a); changed {
			return t.db.Save(ctx, tx, t.name, a)
		}
		return nil
	}); err != nil {
		return t.errDecision(ctx, err)
	}
	return nil
}

// errDecision is errEvidence for a step of an operation. A timeout of the
// database itself is not the end of ctx, and the step can be repeated.
func (t *TrackedView[Tx]) errDecision(ctx context.Context, err error) error {
	if _, ended := engine.ContextCode(err); ended && ctx.Err() == nil {
		return connect.Errorf(connect.CodeUnavailable, "cannot reach the evidence of %s: %v", t.r.name, err)
	}
	return t.errEvidence(err)
}

// AbortSwitch ends a switch or a rebuild of this View without its change. The
// former generation stays public, and everything goes on as before. Any
// generation of the View can call it. It returns nil when the operation was
// aborted before, and FailedPrecondition once the new generation is public.
func (t *TrackedView[Tx]) AbortSwitch(ctx context.Context, operationID string) (err error) {
	ctx, end := t.r.app.telemetry.start(ctx, "urdr.view_abort", attribute.String("urdr.operation", operationID), attribute.String("urdr.reactor", t.r.name))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	now, err := t.r.app.cell.ReadView(ctx, v.ReadViewRequest_builder{View: t.name, OperationId: operationID}.Build())
	if err != nil {
		return err
	}
	if !now.HasOperation() {
		return connect.Errorf(connect.CodeNotFound, "there is no switch %q of the View %q", operationID, t.name)
	}
	_, err = t.abort(ctx, now.GetSourceEpoch(), now.GetOperation())
	return err
}

// abort commits the abort in the application's database first, because nothing
// may publish the generation once the Cell has gone on without it. Generations
// from before a restore of the Cell are void in that database, whatever it says
// about the operation.
func (t *TrackedView[Tx]) abort(ctx context.Context, epoch string, op *v.ViewSwitch) (*v.ViewSwitch, error) {
	ended := op.GetStage() == v.ViewSwitch_STAGE_ACTIVATED || op.GetStage() == v.ViewSwitch_STAGE_ABORTED
	if !ended && op.GetEpoch() == epoch {
		var refused error
		if err := t.authority(ctx, func(a ViewAuthority) (ViewAuthority, bool) {
			after, err := a.abort(op)
			refused = err
			return after, after.Switch != a.Switch
		}); err != nil {
			return nil, err
		}
		if refused != nil {
			return nil, refused
		}
	}
	stage := v.EmissionStage_builder{SourceEpoch: epoch, OperationId: op.GetId(), Number: op.GetNumber(), Actor: ActorFrom(ctx)}.Build()
	out, err := t.r.app.cell.AbortViewSwitch(ctx, v.AbortViewSwitchRequest_builder{Stage: stage}.Build())
	if err != nil {
		return nil, err
	}
	return out.GetOperation(), nil
}

// Retire ends a generation of this View, named as in NewTrackedView, which no
// longer has to be in the App. It never runs or writes again, and its name is
// used up. After Retire returned nil, the application may drop its tables.
//
// It fails with NotFound for a generation that never was, and with
// FailedPrecondition for the one that the Cell serves and
// while an Action that waits for the View has events for which only an older
// generation has evidence. Without the former generation nothing can switch back.
func (t *TrackedView[Tx]) Retire(ctx context.Context, generation string) (err error) {
	name := t.name + "@" + generation
	ctx, end := t.r.app.telemetry.start(ctx, "urdr.view_retire", attribute.String("urdr.reactor", name))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	id, err := t.retirable(ctx, name, generation)
	if err != nil {
		return err
	}
	cell := t.r.app.cell
	now, err := cell.ReadView(ctx, v.ReadViewRequest_builder{View: t.name}.Build())
	if err != nil {
		return err
	}
	_, err = cell.RetireView(ctx, v.RetireViewRequest_builder{SourceEpoch: now.GetSourceEpoch(), View: t.name, Subscriber: name}.Build())
	if err != nil && (id == "" || connect.CodeOf(err) != connect.CodeNotFound) {
		return err // The Cell can have refused one that the database knows.
	}
	if id == "" {
		return nil // There is nothing that could write.
	}
	return t.authority(ctx, func(a ViewAuthority) (ViewAuthority, bool) {
		if slices.Contains(a.Retired, id) {
			return a, false
		}
		a.Retired = append(slices.Clone(a.Retired), id)
		return a, true
	})
}

// retirable returns the ID of a generation in the application's database, or
// nothing if that does not have it.
func (t *TrackedView[Tx]) retirable(ctx context.Context, name, generation string) (id string, err error) {
	own := t.own()
	own.Name = generation
	var refused error
	err = t.db.Snapshot(ctx, func(tx Tx) error {
		e, err := t.db.Evidence(ctx, tx, own, nil)
		if err != nil {
			return err
		}
		if refused = t.accepts(e.Epoch); refused != nil {
			return refused
		}
		if e.Public == generation {
			refused = connect.Errorf(connect.CodeFailedPrecondition, "%s is the public generation in the application's database", name)
			return refused
		}
		id = e.Generation.ID
		return nil
	})
	if refused != nil {
		return "", refused
	}
	if err != nil {
		return "", t.errEvidence(err)
	}
	return id, nil
}

// publishFirst makes the generation public if the View has none of this epoch and
// the Cell serves this one. A database that lost its records gets no other
// generation this way, because that may still be empty.
func (t *TrackedView[Tx]) publishFirst(ctx context.Context, stored ViewGeneration) error {
	var missing bool
	if err := t.db.Snapshot(ctx, func(tx Tx) (err error) {
		missing, err = t.unpublished(ctx, tx)
		return err
	}); err != nil || !missing {
		return err
	}
	now, err := t.r.app.cell.ReadView(ctx, v.ReadViewRequest_builder{View: t.name}.Build())
	if err != nil || now.GetState().GetServing() != t.r.name {
		return err
	}
	return t.db.Transact(ctx, func(tx Tx) error {
		a, err := t.db.Lock(ctx, tx, t.name)
		if err != nil {
			return err
		}
		if err := t.holds(ctx, tx, stored.ID); err != nil {
			return err
		}
		if missing, err := t.unpublished(ctx, tx); err != nil || !missing || !a.Writable(stored.ID) {
			return err
		}
		a.Public = stored.ID
		return t.db.Save(ctx, tx, t.name, a)
	})
}

// unpublished tells whether the View has no public generation, or one from
// before a restore of the Cell, which nobody can read any more.
func (t *TrackedView[Tx]) unpublished(ctx context.Context, tx Tx) (bool, error) {
	own := t.own()
	e, err := t.db.Evidence(ctx, tx, own, nil)
	if err != nil || e.Public == "" || e.Public == t.generation {
		return e.Public == "", err
	}
	own.Name = e.Public
	e, err = t.db.Evidence(ctx, tx, own, nil)
	return e.Generation.Source == own.Source && e.Generation.Epoch != own.Epoch, err
}
