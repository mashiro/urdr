package urdr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/operator"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// ViewStore keeps the evidence of tracked Views in the application's database,
// beside their tables. Tx is the transaction type of that database's driver.
// receipts/postgres implements it for pgx. The database can be another one than
// the Cell's.
//
// The evidence of an event is one record under the View's name, the ID of its
// generation and the event's position. It says ViewApplied or ViewOmitted, and only
// an erasure of the stream changes it. Keep it as long as the generation.
type ViewStore[Tx any] interface {
	// Transact runs fn in one transaction. It commits when fn returns nil and
	// otherwise rolls back and returns an error that wraps fn's. It may run fn
	// again after a conflict.
	Transact(ctx context.Context, fn func(tx Tx) error) error

	// Snapshot runs fn once in a transaction that only reads. Everything fn
	// reads is from one point in time, after every commit that finished before
	// Snapshot was called. It returns fn's error, or one with the code
	// Unavailable when the database went away while fn ran.
	Snapshot(ctx context.Context, fn func(tx Tx) error) error

	// Advance sets the epoch in which this database accepts updates from the
	// source, if it has none yet or one of past, and returns the one it has then.
	// A change waits until every transaction that has called Claim for the source
	// ends. Later ones fail for a generation of another epoch.
	Advance(ctx context.Context, tx Tx, source, epoch string, past []string) (string, error)

	// Register stores g unless the View already has a generation of that name,
	// and returns the stored one. Of two that register together, both get the one
	// that was stored. It makes nothing public, because the Cell can still refuse
	// the generation.
	Register(ctx context.Context, tx Tx, g ViewGeneration) (ViewGeneration, error)

	// Lock returns the authority of a View, or an empty one before Save has stored
	// any. It keeps the authority from changing until tx ends. It also waits for
	// every transaction that has called Claim for the View, and those that call it
	// later wait for tx.
	Lock(ctx context.Context, tx Tx, view string) (ViewAuthority, error)

	// Save stores the authority of a View that tx has locked.
	Save(ctx context.Context, tx Tx, view string, a ViewAuthority) error

	// Claim records the positions as ViewApplied for g in tx, and returns those
	// that had no evidence, exactly as given. Compare them byte for byte: they
	// can differ in case alone. When two transactions claim one position, only
	// one may commit it as new. Claim fails unless g is stored as it is given, its
	// epoch is the one of Advance and the View's authority lets it write
	// (ViewAuthority.Writable). None of these may change until tx ends.
	Claim(ctx context.Context, tx Tx, g ViewGeneration, positions []string) ([]string, error)

	// Evidence reads, in tx, what is known about the generation that has the View
	// and the name of own, about the source of own and about the positions.
	Evidence(ctx context.Context, tx Tx, own ViewGeneration, positions []string) (ViewEvidence, error)
}

// ViewOmissionStore can permanently rule out an update in the application's
// database. This optional capability alone does not authorize a skip or advance
// a subscriber. The caller must first reserve the event in the Cell.
type ViewOmissionStore[Tx any] interface {
	ViewStore[Tx]

	// Omit records ViewOmitted unless Claim or Omit already recorded a result.
	// Return the winning result. It is final only if tx commits. After an
	// uncertain commit, retry with the same generation and position.
	// Require what Claim requires, and that g is public, until tx ends.
	Omit(ctx context.Context, tx Tx, g ViewGeneration, position string) (ViewResult, error)

	// RestoreOmission has the same conditions as Claim. A generation being
	// rebuilt can restore a confirmed prohibition before publication.
	// Return the existing result on a conflict, without overwriting it. If any
	// generation of the View has the position as ViewErased, record nothing and
	// return that. The caller has locked the View.
	RestoreOmission(ctx context.Context, tx Tx, g ViewGeneration, position string) (ViewResult, error)
}

// ViewGeneration is a generation of a tracked View as a ViewStore keeps it.
type ViewGeneration struct {
	// View and Name are the View's name and the generation's.
	View, Name string
	// ID tells this generation from any other that ever had the same name, for
	// example before the tables were lost. The Cell binds the View's progress to
	// it.
	ID string
	// Source identifies the Cell whose events the generation applies.
	Source string
	// Epoch is the epoch of the Cell's log in which the generation was
	// registered. A restore of the Cell starts another one. The tables can then
	// hold events that the Cell no longer has.
	Epoch string
	// Contract identifies what the generation applies and how: its handlers,
	// their event cases and conversions, its revision and its order.
	Contract string
}

// ViewAuthority says which generation of a View queries read and which ones may
// write. One record per View holds it. Generations are named by their IDs, so a
// later generation of the same name never takes over.
type ViewAuthority struct {
	// Public is the generation that queries read, or empty.
	Public string
	// Retired are the generations that never write again.
	Retired []string
	// Erasures counts the erasures in the tables of the View. Whoever erases there
	// locks the authority in the same transaction and adds one, so that a switch
	// does not publish what it compared before.
	Erasures uint64
	// Reconciled is the last epoch of the Cell in which the tables took in the
	// erasures that they could have missed. A View registers only when Evidence
	// returns what Save got.
	Reconciled string
	// Switch is the last operation that changed Public, or the one that runs.
	Switch ViewSwitchRecord
}

// ViewSwitchRecord is what the application's database knows about an operation
// that makes another generation public. Its last stage decides the operation.
type ViewSwitchRecord struct {
	Operation string
	// Number orders the operations of a View. An earlier one never changes what a
	// later one has written.
	Number uint64
	Stage  ViewSwitchStage
	// From is the former public generation, and To the one that follows it.
	From, To string
	// Erasures is the count when the operation froze both generations.
	Erasures uint64
}

// ViewSwitchStage is how far the application's database is with a switch.
type ViewSwitchStage int

const (
	// ViewFrozen says that neither generation may write, until the operation is
	// published or aborted.
	ViewFrozen ViewSwitchStage = iota + 1
	// ViewPublished says that To became the public generation.
	ViewPublished
	// ViewAborted says that the operation never makes To public.
	ViewAborted
)

// Writable tells whether Claim may write for the generation with this ID.
func (a ViewAuthority) Writable(id string) bool {
	frozen := a.Switch.Stage == ViewFrozen && (a.Switch.From == id || a.Switch.To == id)
	return !frozen && !slices.Contains(a.Retired, id)
}

// ViewResult is the final result of one event in one generation.
type ViewResult int

const (
	// ViewApplied says that the update of the event has committed.
	ViewApplied ViewResult = iota + 1
	// ViewOmitted says that the update will never commit.
	ViewOmitted
	// ViewErased says that the stream of the event was erased from the tables of
	// the View. It replaces any other result, and nothing replaces it.
	ViewErased
)

// ViewEvidence is what a ViewStore knows about a generation.
type ViewEvidence struct {
	// Epoch is the one of Advance for the source, or empty when there is none.
	Epoch string
	// Public is the name of the View's public generation, or empty when none is
	// public or its record is gone.
	Public string
	// Reconciled is the one of the View's authority.
	Reconciled string
	// Generation is the stored generation, or zero.
	Generation ViewGeneration
	// Results holds the result of each position that has one.
	Results map[string]ViewResult
}

// TrackedView is a View that records which events it applied in the same
// transaction as its updates, in the application's database. Applied and
// AppliedQuery read that evidence.
type TrackedView[Tx any] struct {
	group
	viewAccess[Tx]
	db          ViewStore[Tx]
	skips       recovery.SkipLedger
	name        string
	generation  string
	projections map[string]projection[Tx]
	// log describes the Cell's log as this process opened it, which never changes.
	log func() viewLog
	// bound is the generation that the Cell accepted.
	bound atomic.Pointer[ViewGeneration]
}

type viewLog struct {
	source, epoch string
	// past are the epochs before, each ended by a restore.
	past []string
}

// projection is the part of a tracked View that applies one stream type.
type projection[Tx any] struct {
	// conversion names how the stream converts stored events, or is empty.
	conversion func() string
	// takes decodes a stored event and reports whether the View applies it.
	takes func(store.Record) (bool, error)
	// prepare decodes the events, each once, and keeps those the View applies.
	prepare func([]store.Record) (pending[Tx], error)
}

// pending is a run of events of one stream type that waits for its transaction.
type pending[Tx any] struct {
	positions []string
	// apply passes the handler the events at the positions that are fresh.
	apply func(ctx context.Context, tx Tx, fresh map[string]bool) error
}

// NewTrackedView registers a generation of a View whose tables are in db. Add
// its handlers with ProjectBatch.
//
// A generation has its own progress in the Cell and its own evidence, and what
// it applies never changes. To change a handler, an event case or an upcaster,
// add a new generation with empty tables of its own. The first generation of a
// View that the Cell accepts is the public one, which AppliedQuery reads. The
// name of the group in the Cell, in metrics and in the console is
// "name@generation".
func NewTrackedView[Tx any](app *App, name, generation string, db ViewStore[Tx], opts ...GroupOption) *TrackedView[Tx] {
	if db == nil {
		panic("urdr: a tracked View needs the application's database")
	}
	for _, part := range []string{name, generation} {
		if !cellatomic.ValidName(part) || strings.ContainsAny(part, "#@") {
			panic(fmt.Sprintf("urdr: invalid name %q of a tracked View or its generation", part))
		}
	}
	t := &TrackedView[Tx]{db: db, name: name, generation: generation, projections: map[string]projection[Tx]{}}
	t.group = addGroup(app, name+"@"+generation, true, opts)
	t.viewAccess = func() operator.View[Tx] { return viewOperator[Tx]{t} }
	if t.r.required {
		// Its contract in the Cell holds an ID that only the application's
		// database gives out, so the emission contract cannot name it.
		panic(fmt.Sprintf("urdr: WithRequiredProcessing on %q: a tracked View cannot own required processing", t.r.name))
	}
	t.log = sync.OnceValue(func() viewLog {
		info := app.cell.PositionInfo()
		l := viewLog{source: info.GetSource(), epoch: info.GetEpoch()}
		for _, past := range info.GetPastEpochs() {
			l.past = append(l.past, past.GetEpoch())
		}
		return l
	})
	t.r.owner = t
	t.r.contract.SetBatch(true)
	t.r.batch = t.project
	t.r.bind = t.bind
	return t
}

// ProjectOption configures ProjectBatch.
type ProjectOption[E proto.Message] func(*projectOptions)

type projectOptions struct {
	cases []func(protoreflect.OneofDescriptor) string
}

// WithCase limits a projection to an event case, named by its getter, for
// example (*cartv1.CartEvent).GetItemAdded. Repeat it for several cases.
func WithCase[E, V proto.Message](get func(E) V) ProjectOption[E] {
	if get == nil {
		panic("urdr: WithCase needs a getter")
	}
	return func(o *projectOptions) {
		o.cases = append(o.cases, func(oneof protoreflect.OneofDescriptor) string { return string(selectedCase(oneof, get).Name()) })
	}
}

// ProjectBatch applies the events of a stream type to a tracked View. Without
// WithCase it takes every case. A View can have one projection per stream type.
//
// Apply gets events that the View has not applied yet, in the order of their
// shard, and writes its updates through tx only. The updates commit together
// with the evidence of these events, or neither does. Apply can run again after
// an error, a conflict or a crash. Different shards can call it concurrently.
//
// The events of one transaction that belong to several stream types reach their
// handlers in turn. After a failure the events come one at a time, which finds
// the failed one. Its stream then waits.
func ProjectBatch[Tx any, S State[S, E], E proto.Message](
	view *TrackedView[Tx],
	stream *Stream[S, E],
	apply func(ctx context.Context, tx Tx, batch []Envelope[E]) error,
	opts ...ProjectOption[E],
) {
	r := view.r
	if apply == nil {
		panic("urdr: ProjectBatch needs a handler")
	}
	if stream.app != r.app {
		panic("urdr: the View and the stream belong to different applications")
	}
	var o projectOptions
	for _, opt := range opts {
		opt(&o)
	}
	var cases []string
	for _, selected := range o.cases {
		c := selected(stream.oneof)
		if slices.Contains(cases, c) {
			panic("urdr: ProjectBatch selects the case " + c + " twice")
		}
		cases = append(cases, c)
	}
	slices.Sort(cases)
	r.addGroupHandler(stream.typ, cases, "", "")

	// take decodes the record once and decides by the converted case.
	take := func(rec store.Record) (e E, taken bool, err error) {
		if e, err = stream.decode(rec); err != nil {
			return e, false, err
		}
		if c := caseOf(e, stream.oneof); c != "" {
			return e, cases == nil || slices.Contains(cases, c), nil
		}
		// A later release wrote this case. It is none of the selected ones. But a
		// View of every case needs it, and so may one whose upcaster in that
		// release turns it into a selected case.
		newer := rec.Case != "" && stream.oneof.Fields().ByName(protoreflect.Name(rec.Case)) == nil
		if newer && cases != nil && stream.conversion() == "" {
			return e, false, nil
		}
		failed := connect.Errorf(connect.CodeFailedPrecondition,
			"this release does not know the event %q in version %d of %s: upgrade the processes that read it first", rec.Case, rec.Version, rec.Stream)
		if newer { // Otherwise the upcaster has dropped the case.
			failed = cellatomic.EventUnknown(failed, cellatomic.EventNeed{Type: stream.typ, Number: stream.caseOf(e, rec.Data), Code: true}, rec.Stream.ID, stream.app.source)
		}
		return e, false, failed
	}
	p := projection[Tx]{
		conversion: stream.conversion,
		takes: func(rec store.Record) (bool, error) {
			_, taken, err := take(rec)
			return taken, err
		},
		prepare: func(records []store.Record) (pending[Tx], error) {
			var positions []string
			var events []Envelope[E]
			for _, rec := range records {
				e, taken, err := take(rec)
				if err != nil {
					return pending[Tx]{}, err
				}
				if taken {
					positions = append(positions, rec.Position)
					events = append(events, envelope(rec, e))
				}
			}
			return pending[Tx]{positions, func(ctx context.Context, tx Tx, fresh map[string]bool) error {
				var batch []Envelope[E]
				for _, e := range events {
					if fresh[e.Position] {
						batch = append(batch, e)
					}
				}
				if len(batch) == 0 {
					return nil
				}
				return apply(ctx, tx, batch)
			}}, nil
		},
	}
	view.projections[stream.typ] = p
	r.addHandler(stream.typ, func() []string {
		if p.conversion() != "" {
			return nil // A conversion can give a stored event another case.
		}
		return cases
	}, func(ctx context.Context, rec store.Record, _ *cause) error {
		_, err := view.commit(ctx, []store.Record{rec})
		return err
	})
}

// contract returns the fixed contract without the generation's ID, which only
// the application's database knows.
func (t *TrackedView[Tx]) contract() *v.GroupContract {
	g := proto.CloneOf(t.r.contract)
	for _, h := range g.GetHandlers() {
		h.SetConversion(t.projections[h.GetStreamType()].conversion())
	}
	return g
}

// own describes the generation as this process registers it, without an ID.
func (t *TrackedView[Tx]) own() ViewGeneration {
	return ViewGeneration{
		View: t.name, Name: t.generation,
		Source:   t.log().source,
		Epoch:    t.log().epoch,
		Contract: cellstate.ContractID(t.contract()),
	}
}

// bind registers the generation in the application's database and returns the
// contract that binds the progress in the Cell to it. A database that lost the
// generation gives it another ID, which the Cell then refuses. Only when the Cell
// has accepted the contract, accepted lets workers and queries use the
// generation. Both can run again after an error or a crash.
func (t *TrackedView[Tx]) bind(ctx context.Context, req *v.StartSubscriberRequest_builder) (contract *v.GroupContract, accepted func(context.Context) error, err error) {
	contract = t.contract()
	if len(contract.GetHandlers()) == 0 {
		return contract, nil, nil // The Cell refuses it. Store nothing.
	}
	stored, err := t.register(ctx)
	if err != nil {
		return nil, nil, err
	}
	if req.RestoredOmissions, err = t.restoreOmissions(ctx, stored); err != nil {
		return nil, nil, err
	}
	contract.SetGeneration(stored.ID)
	return contract, func(ctx context.Context) error {
		if err := t.publishFirst(ctx, stored); err != nil {
			return fmt.Errorf("urdr: publishing %s in the application's database: %w", t.r.name, t.notHeld(ctx, err))
		}
		t.bound.Store(&stored)
		return nil
	}, nil
}

func (t *TrackedView[Tx]) register(ctx context.Context) (ViewGeneration, error) {
	want := t.own()
	want.ID = NewID()
	var stored ViewGeneration
	for tried := false; ; tried = true {
		behind := false
		if err := t.db.Transact(ctx, func(tx Tx) error {
			// This keeps out the workers from before a restore.
			epoch, err := t.db.Advance(ctx, tx, want.Source, want.Epoch, t.log().past)
			if err != nil {
				return err
			}
			if err := t.accepts(epoch); err != nil {
				return err
			}
			e, err := t.db.Evidence(ctx, tx, want, nil)
			if behind = e.Reconciled != want.Epoch; err != nil || behind {
				return err
			}
			stored, err = t.db.Register(ctx, tx, want)
			return err
		}); err != nil {
			return ViewGeneration{}, fmt.Errorf("urdr: registering %s in the application's database: %w", t.r.name, err)
		}
		if !behind {
			return stored, t.owns(stored)
		}
		if tried {
			return ViewGeneration{}, fmt.Errorf("urdr: registering %s: the ViewStore must keep all of ViewAuthority, and return its Reconciled in ViewEvidence", t.r.name)
		}
		if err := t.eraseAgain(ctx); err != nil {
			return ViewGeneration{}, fmt.Errorf("urdr: erasing from %s what was erased before the Cell was restored: %w", t.r.name, err)
		}
	}
}

// accepts refuses to use an application's database in an epoch that this
// process does not know. The Cell was restored since the process opened it, or
// the database has seen another restore than this Cell. An epoch from before is
// no reason to refuse, because the next registration ends it.
func (t *TrackedView[Tx]) accepts(epoch string) error {
	if epoch == "" || epoch == t.log().epoch || slices.Contains(t.log().past, epoch) {
		return nil
	}
	return cellatomic.ViewRestored(cellstate.Refused("the application's database of %s is in another epoch than this process: the Cell was restored", t.r.name))
}

// notHeld returns why the application's database refused the generation in a
// transaction that failed with err, or err when that was not the reason.
func (t *TrackedView[Tx]) notHeld(ctx context.Context, err error) error {
	var refused error
	if failed := t.db.Snapshot(ctx, func(tx Tx) error {
		e, err := t.db.Evidence(ctx, tx, t.own(), nil)
		if err != nil {
			return err
		}
		if refused = t.accepts(e.Epoch); refused == nil && e.Generation != (ViewGeneration{}) {
			refused = t.owns(e.Generation)
		}
		return nil
	}); failed != nil || refused == nil {
		return err
	}
	return refused
}

// owns refuses a stored generation that is not the one this process registers.
func (t *TrackedView[Tx]) owns(stored ViewGeneration) error {
	want := t.own()
	want.ID = stored.ID
	switch {
	case stored.ID == "":
		return errors.New("urdr: the application's database returned a generation without an ID")
	case stored.Source != want.Source:
		return cellstate.Refused("the application's database holds %s of another Cell: use the database of this one or a new generation", t.r.name)
	case stored.Epoch != want.Epoch:
		return cellatomic.ViewRestored(cellstate.Refused("the application's database holds %s from before the Cell was restored: rebuild the View as a new generation (ops.BeginRebuild)", t.r.name))
	case stored != want:
		return cellstate.Refused("the application's database holds %s with other handlers, event cases, conversions, revision or order: use a new generation", t.r.name)
	}
	return nil
}

// project applies the events of one grant in one transaction. On a failure it
// returns the index of the first event it wanted to apply.
func (t *TrackedView[Tx]) project(ctx context.Context, records []store.Record) (int, error) {
	first := slices.IndexFunc(records, func(rec store.Record) bool { return t.projections[rec.Stream.Type].takes != nil })
	if first < 0 {
		return len(records), nil
	}
	tel := t.r.app.telemetry
	who := reactorAttrs(t.r)
	ctx, span := tel.tracer.Start(ctx, "urdr.observe "+t.r.name)
	applied, err := t.commit(ctx, records)
	err = t.r.handlerError(err)
	tel.endReaction(ctx, span, who, int64(applied), err)
	if err != nil {
		return first, err
	}
	return len(records), nil
}

// commit applies what the View takes of the records, together with the
// evidence, and returns how many events that were. Without any it does not use
// the database.
func (t *TrackedView[Tx]) commit(ctx context.Context, records []store.Record) (applied int, err error) {
	var runs []pending[Tx]
	var positions []string
	for len(records) > 0 {
		typ := records[0].Stream.Type
		n := slices.IndexFunc(records, func(rec store.Record) bool { return rec.Stream.Type != typ })
		if n < 0 {
			n = len(records)
		}
		if p, ok := t.projections[typ]; ok {
			run, err := p.prepare(records[:n])
			if err != nil {
				return 0, err
			}
			runs = append(runs, run)
			positions = append(positions, run.positions...)
		}
		records = records[n:]
	}
	if len(positions) == 0 {
		return 0, nil
	}
	g := t.bound.Load()
	if g == nil {
		// Only urdrtest.React runs a handler that no Migrate or Run started.
		stored, err := t.register(ctx)
		if err != nil {
			return 0, err
		}
		g = &stored
	}
	held := true
	err = t.db.Transact(ctx, func(tx Tx) error {
		claimed, err := t.db.Claim(ctx, tx, *g, positions)
		if held = err == nil; !held {
			return err
		}
		fresh := make(map[string]bool, len(claimed))
		for _, pos := range claimed {
			fresh[pos] = true
		}
		applied = 0
		for _, pos := range positions {
			if fresh[pos] {
				applied++
			}
		}
		if applied != len(fresh) {
			return errors.New("urdr: Claim returned positions it was not given")
		}
		for _, run := range runs {
			if err := run.apply(ctx, tx, fresh); err != nil {
				return err
			}
		}
		return nil
	})
	if !held {
		err = t.notHeld(ctx, err)
	}
	return applied, err
}
