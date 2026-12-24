package urdr

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// ViewErasureStore can erase a stream from the tables and the evidence of a View
// in one transaction. OnErase needs it. receipts/postgres implements it.
type ViewErasureStore[Tx any] interface {
	ViewStore[Tx]

	// Erase records in tx, which has locked the View, that the operation erases
	// these events. It changes their result to ViewErased in every generation of
	// the View that the database holds, and adds it where there is none, so that
	// Claim never returns one of them again. Return these generations.
	//
	// If a committed transaction has recorded the operation before, change
	// nothing and report done. Keep that record for as long as the View. The
	// operation ID and the epoch together name the operation.
	Erase(ctx context.Context, tx Tx, view string, e ViewErasure) (generations []ViewGeneration, done bool, err error)
}

// ViewErasure is what an operation erases from a View.
type ViewErasure struct {
	// Operation is unique in the epoch in which it began.
	Operation, Epoch string
	// Positions are those of all events of the stream. There are none when the
	// Cell has erased them before.
	Positions []string
}

// EraseOption configures OnErase.
type EraseOption func(*eraseOptions)

type eraseOptions struct{ rebuild bool }

// WithRebuildAfterErase says that no generation of the View is of use after an
// erasure, for example because its totals include the erased stream. The function
// of OnErase then empties the tables. The erasure leaves the View without a
// public generation: AppliedQuery fails with AppliedNotPublic, and an Action with
// WithPublicView waits. Build a new generation and make it public with
// TrackedView.BeginRebuild.
//
// Before such an erasure is decided it holds back the commands that store events
// for these Actions, and waits until they have handled the earlier ones, also of
// other streams.
func WithRebuildAfterErase() EraseOption { return func(o *eraseOptions) { o.rebuild = true } }

// viewEraser erases from one View, whose transaction type it hides.
type viewEraser struct {
	rebuild bool
	// run erases what the operation covers, or tries to and rolls back.
	run func(ctx context.Context, op *v.StreamErasure, positions []string, trial bool) error
}

type eraserKey struct{ view, streamType string }

// OnErase registers how a tracked View erases one stream. It covers every
// generation of the View, also those that this App no longer has, so register it
// once per View and stream type, with any of them. Stream.BeginErasure needs it
// for each View that applies the stream.
//
// Erase gets the name of a generation as in NewTrackedView, and is called for
// each one that the application's database holds. It must remove everything that
// the generation's tables have of the stream, through tx only, and leave the
// other streams alone. The erasure of the evidence commits with it. Erase also
// runs in a transaction that is rolled back, before the operation is decided. So
// an erasure that cannot succeed fails while it can still be aborted. It can run
// again after an error or a crash, and must not do anything outside of tx.
//
// The database of the View must implement ViewErasureStore.
func OnErase[Tx any, S State[S, E], E proto.Message](
	view *TrackedView[Tx],
	stream *Stream[S, E],
	erase func(ctx context.Context, tx Tx, generation, id string) error,
	opts ...EraseOption,
) {
	if erase == nil {
		panic("urdr: OnErase needs a function")
	}
	app := view.r.app
	if stream.app != app {
		panic("urdr: the View and the stream belong to different applications")
	}
	db, ok := view.db.(ViewErasureStore[Tx])
	if !ok {
		panic(fmt.Sprintf("urdr: OnErase: the database of the View %q does not implement ViewErasureStore", view.name))
	}
	key := eraserKey{view.name, stream.typ}
	if app.erasers[key] != nil {
		panic(fmt.Sprintf("urdr: OnErase is registered twice for the View %q and the stream %q", view.name, stream.typ))
	}
	var o eraseOptions
	for _, opt := range opts {
		opt(&o)
	}
	if app.erasers == nil {
		app.erasers = map[eraserKey]*viewEraser{}
	}
	app.erasers[key] = &viewEraser{rebuild: o.rebuild, run: func(ctx context.Context, op *v.StreamErasure, positions []string, trial bool) error {
		return view.erase(ctx, db, op, positions, erase, o.rebuild, trial)
	}}
}

// errTrial rolls a trial back.
var errTrial = errors.New("urdr: the erasure was only tried")

// erase runs the application's function and changes the evidence and the
// authority of the View in one transaction.
func (t *TrackedView[Tx]) erase(ctx context.Context, db ViewErasureStore[Tx], op *v.StreamErasure, positions []string, erase func(context.Context, Tx, string, string) error, rebuild, trial bool) error {
	serving := ""
	if trial {
		now, err := t.r.app.cell.ReadView(ctx, v.ReadViewRequest_builder{View: t.name}.Build())
		if err != nil {
			return err
		}
		serving = now.GetState().GetServing()
	}
	var refused error
	err := db.Transact(ctx, func(tx Tx) error {
		refused = nil
		a, err := db.Lock(ctx, tx, t.name)
		if err != nil {
			return err
		}
		e, err := db.Evidence(ctx, tx, t.own(), nil)
		if err != nil {
			return err
		}
		if refused = t.accepts(e.Epoch); refused != nil {
			return refused
		}
		generations, done, err := db.Erase(ctx, tx, t.name, ViewErasure{Operation: op.GetOperationId(), Epoch: op.GetEpoch(), Positions: positions})
		if err != nil || done {
			return err
		}
		generations = slices.DeleteFunc(generations, func(g ViewGeneration) bool { return g.Source != t.log().source })
		if trial && !slices.ContainsFunc(generations, func(g ViewGeneration) bool { return t.name+"@"+g.Name == serving }) {
			refused = connect.Errorf(connect.CodeFailedPrecondition,
				"the application's database does not hold %s, which the Cell serves: abort the erasure and rebuild the View (TrackedView.BeginRebuild) first", serving)
			return refused
		}
		for _, g := range generations {
			if err := erase(ctx, tx, g.Name, op.GetStreamId()); err != nil {
				refused = fmt.Errorf("urdr: erasing the stream from %s@%s: %w", t.name, g.Name, err)
				return refused
			}
		}
		a.Erasures++
		if rebuild {
			a = a.void(op, t.name, generations)
		}
		if err := db.Save(ctx, tx, t.name, a); err != nil {
			return err
		}
		if trial {
			return errTrial
		}
		return nil
	})
	switch {
	case err == nil || trial && errors.Is(err, errTrial):
		return nil
	case refused != nil && ctx.Err() == nil:
		return refused
	default:
		return t.errDecision(ctx, err)
	}
}

// void ends the generations that take part in the operation. One that the Cell
// has not accepted has empty tables and can still begin.
func (a ViewAuthority) void(op *v.StreamErasure, view string, generations []ViewGeneration) ViewAuthority {
	a.Public = ""
	a.Retired = slices.Clone(a.Retired)
	for _, p := range op.GetParticipants() {
		for _, g := range generations {
			if p.GetView() == view && slices.Contains(p.GetGenerations(), view+"@"+g.Name) && !slices.Contains(a.Retired, g.ID) {
				a.Retired = append(a.Retired, g.ID)
			}
		}
	}
	return a
}

// Erasure is an operation that erases one stream from the Cell and from every
// tracked View that applies it. Stream.BeginErasure starts one and App.Erasure
// finds it again. Complete or Abort ends it.
type Erasure struct {
	app   *App
	epoch string
	op    *v.StreamErasure
}

// OperationID returns the ID that BeginErasure was given.
func (e *Erasure) OperationID() string { return e.op.GetOperationId() }

// StreamType returns the type of the stream.
func (e *Erasure) StreamType() string { return e.op.GetStreamType() }

// StreamID returns the ID of the stream.
func (e *Erasure) StreamID() string { return e.op.GetStreamId() }

// Decided tells whether the operation was past the point of no return when this
// process last asked. Then Abort fails, and only Complete ends it.
func (e *Erasure) Decided() bool {
	return e.op.GetStage() == v.StreamErasure_STAGE_DECIDED || e.op.GetStage() == v.StreamErasure_STAGE_ERASED
}

// BeginErasure starts to erase a stream for good: its events, snapshots, unique
// claims and steps in the Cell, and what the tracked Views keep of it. It fixes
// the Views that take part, with all of their generations. Each needs OnErase
// for the stream type in the App that has it.
//
// From then on commands on the stream fail with Unavailable. The operation
// waits, as Delete does, until every started subscriber and every reactor of this
// App has passed the last event, subject to WithIgnoredSubscribers. It also keeps
// out new subscribers that would still get events of this stream type and
// switches of these Views, until it ends.
//
// operationID names the erasure for good. Calling again with it, from any
// process, returns the same operation, also when it has ended.
//
// A handler without a tracked View has to erase what it keeps by itself, for
// example when it observes an event that says so.
func (s *Stream[S, E]) BeginErasure(ctx context.Context, id, operationID string, opts ...DeleteOption) (_ *Erasure, err error) {
	var o deleteOptions
	for _, opt := range opts {
		opt(&o)
	}
	ctx, end := s.app.telemetry.start(ctx, "urdr.erasure", attribute.String("urdr.operation", operationID), streamAttr(s.ref(id).String()))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	var followers []string
	for _, r := range s.app.reactors {
		followers = append(followers, r.name)
		if name, _, tracked := cellstate.TrackedView(r.name); tracked && r.contract.GetView() && s.app.erasers[eraserKey{name, s.typ}] == nil &&
			slices.ContainsFunc(r.contract.GetHandlers(), func(h *v.GroupHandler) bool { return h.GetStreamType() == s.typ }) {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "the View %q applies the stream %q and has no OnErase for it", name, s.typ)
		}
	}
	if err := s.app.cell.Migrate(ctx); err != nil {
		return nil, err
	}
	now, err := s.app.cell.ReadErasure(ctx, v.ReadErasureRequest_builder{OperationId: operationID}.Build())
	if err != nil {
		return nil, err
	}
	out, err := s.app.cell.BeginErasure(ctx, v.BeginErasureRequest_builder{SourceEpoch: now.GetSourceEpoch(), OperationId: operationID,
		StreamType: s.typ, StreamId: id, Subscribers: followers, IgnoredSubscribers: o.ignored}.Build())
	if err != nil {
		return nil, err
	}
	return &Erasure{app: s.app, epoch: now.GetSourceEpoch(), op: out.GetErasure()}, nil
}

// Erasure finds the operation that BeginErasure began with this ID, in any
// process and also after its end. It fails with NotFound when there is none.
func (a *App) Erasure(ctx context.Context, operationID string) (*Erasure, error) {
	out, err := a.cell.ReadErasure(ctx, v.ReadErasureRequest_builder{OperationId: operationID}.Build())
	if err != nil {
		return nil, undecided(err)
	}
	if !out.HasErasure() {
		return nil, connect.Errorf(connect.CodeNotFound, "there is no erasure %q", operationID)
	}
	return &Erasure{app: a, epoch: out.GetSourceEpoch(), op: out.GetErasure()}, nil
}

// Erasures returns the operations that have not ended. After a crash, call
// Complete or Abort on each of them.
func (a *App) Erasures(ctx context.Context) ([]*Erasure, error) {
	out, err := a.cell.ListErasures(ctx, new(v.ListErasuresRequest))
	if err != nil {
		return nil, undecided(err)
	}
	var all []*Erasure
	for _, op := range out.GetErasures() {
		all = append(all, &Erasure{app: a, epoch: out.GetSourceEpoch(), op: op})
	}
	return all, nil
}

// Complete waits until everything has handled the stream, tries the erasure in
// each View of this App, decides the operation, and then erases from these Views
// and from the Cell. It returns nil when the stream is gone everywhere, also when
// that happened before.
//
// Views of another App are its own business: Complete waits until that App has
// called it for the same operation. Keep the workers of all subscribers running.
//
// When ctx ends first or a function of OnErase fails, the operation stays: call
// Complete again, from any process, or Abort. The stream takes no command until
// then. Once the operation is decided, only Complete can end it. The error is
// like that of EmissionChange.Complete.
func (e *Erasure) Complete(ctx context.Context) (err error) {
	ctx, end := e.app.telemetry.start(ctx, "urdr.erasure_complete", attribute.String("urdr.operation", e.OperationID()))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	if err := e.refresh(ctx); err != nil {
		return err
	}
	waitsFor := slices.Clone(e.op.GetSubscribers())
	for _, p := range e.op.GetParticipants() {
		waitsFor = append(waitsFor, p.GetGenerations()...)
	}
	var wait changeWait
	for attempt := 1; ; attempt++ {
		switch e.op.GetStage() {
		case v.StreamErasure_STAGE_ERASED:
			e.app.cache.forgetStream(e.ref())
			return nil
		case v.StreamErasure_STAGE_ABORTING, v.StreamErasure_STAGE_ABORTED:
			return connect.Errorf(connect.CodeFailedPrecondition, "the erasure %q was aborted: use another operation ID", e.OperationID())
		case v.StreamErasure_STAGE_UNSPECIFIED, v.StreamErasure_STAGE_PREPARING, v.StreamErasure_STAGE_DECIDED:
		}
		before := e.op
		err := e.advance(ctx)
		if err == nil {
			attempt, wait = 0, changeWait{logged: wait.logged}
			continue
		}
		if ended := contextEnd(ctx, err); ended != nil {
			return wait.end(ended, false)
		}
		if code := connect.CodeOf(err); emission.IsChanged(err) || code != connect.CodeAborted && code != connect.CodeUnavailable && !emission.IsDraining(err) {
			return err
		}
		if before != e.op {
			attempt = 1
		}
		wait.observe(ctx, e.app, "an erasure waits for the subscribers or the Views of the stream", e.OperationID(), waitsFor, err)
		if !remoteRetry(ctx, attempt) {
			return wait.end(ctx.Err(), true)
		}
		if err := e.refresh(ctx); err != nil {
			if ended := contextEnd(ctx, err); ended != nil {
				return wait.end(ended, true)
			}
			return err
		}
	}
}

// refresh asks how far the operation is. Another process can have gone on, or a
// call whose answer got lost. A Cell that is away tells it later.
func (e *Erasure) refresh(ctx context.Context) error {
	now, err := e.app.cell.ReadErasure(ctx, v.ReadErasureRequest_builder{OperationId: e.OperationID()}.Build())
	if now.HasErasure() {
		e.op = now.GetErasure()
	}
	if connect.CodeOf(err) == connect.CodeUnavailable && ctx.Err() == nil {
		return nil
	}
	return err
}

func (e *Erasure) ref() store.StreamRef {
	return store.StreamRef{Type: e.StreamType(), ID: e.StreamID()}
}

// advance does all that this process can do in the stage of the operation.
func (e *Erasure) advance(ctx context.Context) error {
	cell := e.app.cell
	if !e.Decided() {
		if err := e.each(ctx, v.ErasureParticipant_STATE_LISTED, func(view string, r *viewEraser, positions []string) (*v.StreamErasure, error) {
			if err := r.run(ctx, e.op, positions, true); err != nil {
				return nil, err
			}
			out, err := cell.ReadyErasure(ctx, v.ReadyErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID(), View: view, Rebuild: r.rebuild}.Build())
			return out.GetErasure(), err
		}); err != nil {
			return err
		}
		out, err := cell.DecideErasure(ctx, v.DecideErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID()}.Build())
		if err != nil {
			return err
		}
		e.op = out.GetErasure()
		e.app.cache.forgetStream(e.ref())
		return nil
	}
	if err := e.each(ctx, v.ErasureParticipant_STATE_READY, func(view string, r *viewEraser, positions []string) (*v.StreamErasure, error) {
		if err := r.run(ctx, e.op, positions, false); err != nil {
			return nil, err
		}
		out, err := cell.ConfirmErasure(ctx, v.ConfirmErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID(), View: view}.Build())
		return out.GetErasure(), err
	}); err != nil {
		return err
	}
	out, err := cell.FinishErasure(ctx, v.FinishErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID()}.Build())
	if err == nil {
		e.op = out.GetErasure()
	}
	return err
}

// each calls do for the participants in the state that this App has a function
// for. The Cell names the others when it refuses to go on.
func (e *Erasure) each(ctx context.Context, state v.ErasureParticipant_State, do func(view string, r *viewEraser, positions []string) (*v.StreamErasure, error)) error {
	var positions []string
	read := false
	for _, p := range e.op.GetParticipants() {
		r := e.app.erasers[eraserKey{p.GetView(), e.StreamType()}]
		if p.GetState() != state || r == nil {
			continue
		}
		if !read {
			var err error
			if positions, err = e.positions(ctx); err != nil {
				return err
			}
			read = true
		}
		op, err := do(p.GetView(), r, positions)
		if err != nil {
			return err
		}
		e.op = op
	}
	return nil
}

// positions reads the positions of all events of the stream. The Cell keeps them
// until every View has confirmed.
func (e *Erasure) positions(ctx context.Context) (all []string, err error) {
	for after := uint64(0); ; {
		page, err := e.app.cell.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: e.StreamType(), StreamId: e.StreamID(), AfterVersion: after}.Build())
		if err != nil || len(page.GetRecords()) == 0 {
			return all, err
		}
		for _, r := range page.GetRecords() {
			all, after = append(all, r.GetPosition()), r.GetVersion()
		}
	}
}

// Abort ends the operation without erasing anything, and the stream takes
// commands again. It returns nil when the operation was aborted before, and fails
// with FailedPrecondition once it is decided.
func (e *Erasure) Abort(ctx context.Context) (err error) {
	ctx, end := e.app.telemetry.start(ctx, "urdr.erasure_abort", attribute.String("urdr.operation", e.OperationID()))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	aborted, err := e.app.cell.AbortErasure(ctx, v.AbortErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID()}.Build())
	if err != nil {
		return err
	}
	e.op = aborted.GetErasure()
	released, err := e.app.cell.ReleaseErasure(ctx, v.ReleaseErasureRequest_builder{SourceEpoch: e.epoch, OperationId: e.OperationID()}.Build())
	if err == nil {
		e.op = released.GetErasure()
	}
	return err
}
