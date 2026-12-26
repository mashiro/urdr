package urdr

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// maxVersionName bounds the version names that the application chooses, so
// that two of them fit in one storage key.
const maxVersionName = 255

// eventRules is what a stream declares to the emission contract.
type eventRules struct {
	conversion string
	// becomes lists the cases that the upcaster changes, by field number. It is
	// nil when the upcaster may turn any case into any other.
	becomes map[int32][]int32
	claims  []*v.ClaimRule
	// ignorable and readsOnly have the field numbers of the events that Ignorable
	// and ReadsOnly name.
	ignorable, readsOnly []int32
}

// allows tells whether the upcaster may turn an event of one case into the
// other. An event that this release does not know has none.
func (r eventRules) allows(from, to protoreflect.FieldDescriptor) bool {
	switch {
	case r.becomes == nil || from == nil:
		return true
	case to == nil:
		return false
	case from.Number() == to.Number():
		return true
	}
	return slices.Contains(r.becomes[int32(from.Number())], int32(to.Number()))
}

func (s *Stream[S, E]) declared() *v.EmissionType {
	t := v.EmissionType_builder{StreamType: s.typ, EventUnion: string(s.oneof.Parent().FullName()),
		Conversion: s.rules.conversion, AnyCase: s.rules.conversion != "" && s.rules.becomes == nil, Claims: s.rules.claims}
	fields := s.oneof.Fields()
	for i := range fields.Len() {
		n := int32(fields.Get(i).Number())
		t.Cases = append(t.Cases, v.EmissionCase_builder{Number: n, Name: string(fields.Get(i).Name()), Becomes: s.rules.becomes[n], Ignorable: slices.Contains(s.rules.ignorable, n)}.Build())
	}
	return t.Build()
}

// declared is the part of the emission contract that this App knows.
func (a *App) declared() (*v.EmissionContract, error) {
	c := new(v.EmissionContract)
	for _, declare := range a.emits {
		c.SetTypes(append(c.GetTypes(), declare()))
	}
	for _, l := range a.lists {
		c.SetLists(append(c.GetLists(), l.declared()))
	}
	for _, r := range a.reactors {
		if !r.required {
			continue
		}
		for _, h := range r.contract.GetHandlers() {
			if h.GetOptionalProcessing() {
				continue
			}
			c.SetRequired(append(c.GetRequired(), v.RequiredProcessing_builder{
				Subscriber: r.name, ContractId: cellstate.ContractID(r.contract), ProcessingId: h.GetProcessingId(),
				StreamType: h.GetStreamType(), Cases: h.GetCases(),
			}.Build()))
		}
	}
	return emission.Normalize(c)
}

// emissionView is one version of the emission contract as this App sees it.
type emissionView struct {
	version  uint64
	contract *v.EmissionContract
	declared *v.EmissionContract
	permits  map[string]*v.EmissionPermit
	// refused tells why this release cannot write a stream type.
	refused map[string]error
	// unsettled has the stream types of which the Cell keeps other lists than
	// this release makes.
	unsettled map[string]bool
	// unmade tells why commands of this release cannot decide beside another one.
	// The contract does not have the lists then.
	unmade error
	// problem says what eventProblems found.
	problem string
	read    time.Time
}

// emissionKnown keeps the last view. A stale one is never wrong for long,
// because the Cell compares it in the transaction that writes.
type emissionKnown struct {
	latest atomic.Pointer[emissionView]
	// turn lets one caller read the contract for all that wait.
	turn chan struct{}
}

// emissionRetry spaces the reads of a contract that this release cannot follow.
const emissionRetry = time.Second

func (a *App) emissionNow(ctx context.Context) (*emissionView, error) {
	if view := a.emitted.latest.Load(); view != nil {
		return view, nil
	}
	return a.readEmission(ctx, nil)
}

// readEmission reads the contract, unless someone has replaced the old view. It
// adds what this App declares and no stored event contradicts.
func (a *App) readEmission(ctx context.Context, old *emissionView) (*emissionView, error) {
	select {
	case a.emitted.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-a.emitted.turn }()
	if view := a.emitted.latest.Load(); view != old {
		return view, nil
	}
	declared, err := a.declared()
	if err != nil {
		return nil, err
	}
	current, err := a.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil {
		return nil, err
	}
	epoch, state, contract := a.cell.Epoch(), current.GetState(), current.GetContract()
	refused := emission.Refusals(contract, declared)
	problem := ""
	if err := a.eventProblems(contract, nil); err != nil {
		problem = err.Error()
		if old == nil || old.problem != problem {
			slog.WarnContext(ctx, "urdr: this release and others do not know the same events; see ops.CheckEmission", "err", err)
		}
	}
	if len(refused) > 0 || emission.NewMark(contract, declared) || len(emission.Missing(contract, declared)) > 0 || emission.NewRule(contract, declared) {
		out, err := a.cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: epoch, Declared: declared, RunningLists: a.runningLists()}.Build())
		switch {
		case err == nil:
			state, contract = out.GetState(), out.GetContract()
			refused = emission.Refusals(contract, declared)
		case !emission.IsClosed(err):
			return nil, err
		default:
			// An operation is running. Another release can have said meanwhile what it
			// does with a list.
			if current, err = a.cell.ReadEmission(ctx, &v.ReadEmissionRequest{}); err != nil {
				return nil, err
			}
			state, contract = current.GetState(), current.GetContract()
			refused = emission.Refusals(contract, declared)
		}
	}
	view := &emissionView{version: state.GetVersion(), contract: contract, declared: declared,
		permits: emission.Permits(epoch, state, declared), refused: refused,
		unsettled: emission.OtherLists(contract, declared), unmade: a.admit(contract), problem: problem, read: time.Now()}
	a.emitted.latest.Store(view)
	return view, nil
}

// missing returns what this release cannot do before an operation, or nil.
func (e *emissionView) missing() error {
	var errs []error
	for _, typ := range slices.Sorted(maps.Keys(e.refused)) {
		errs = append(errs, e.refused[typ])
	}
	if e.unmade != nil {
		errs = append(errs, e.unmade)
	}
	if lacks := emission.Missing(e.contract, e.declared); len(lacks) > 0 {
		errs = append(errs, connect.Errorf(connect.CodeFailedPrecondition, "the emission contract of this Cell does not have %s", strings.Join(lacks, ", ")))
	}
	return errors.Join(errs...)
}

// CheckEmission implements operator.App.
func (a appOperator) CheckEmission(ctx context.Context) error {
	// Reading the contract below adds the events to it.
	current, err := a.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil {
		return undecided(err)
	}
	living, err := a.listProcesses(ctx)
	if err != nil {
		return undecided(err)
	}
	if err := a.eventProblems(current.GetContract(), living); err != nil {
		return err
	}
	view, err := a.readEmission(ctx, a.emitted.latest.Load())
	if err != nil {
		return undecided(err)
	}
	if err := view.missing(); err != nil {
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	}
	return nil
}

// extendEmission is CheckEmission for a process that starts. The rest of the
// App works without the operation.
func (a *App) extendEmission(ctx context.Context) error {
	view, err := a.readEmission(ctx, a.emitted.latest.Load())
	if err != nil {
		return err
	}
	if err := view.missing(); err != nil {
		slog.WarnContext(ctx, "urdr: this release needs a change of the emission contract; see ops.BeginEmissionChange", "err", err)
	}
	return nil
}

// maxContractChanges bounds how often one commit follows a new contract.
const maxContractChanges = 8

// workFrom is the key of a context for the epoch of a Cell that the work of the
// context comes from. A handler can also send commands to another Cell, which
// has its own.
type workFrom struct{ source string }

// work is where an event or a timer comes from. What is done because of it must
// not get into the Cell after a restore, which may not have the event. Without
// an epoch it is unknown, and nothing is refused.
type work struct{ source, epoch string }

// in adds the work to ctx, for every App of the same Cell.
func (w work) in(ctx context.Context) context.Context {
	if w.epoch == "" {
		return ctx
	}
	return context.WithValue(ctx, workFrom{w.source}, w.epoch)
}

// workIn returns what ctx knows about work of this App's Cell.
func (a *App) workIn(ctx context.Context) work {
	epoch, _ := ctx.Value(workFrom{a.source}).(string)
	return work{a.source, epoch}
}

// ownWork is what this App takes from its Cell. A Cell stays in the epoch that
// it was opened in, and the storage refuses its calls after a restore.
func (a *App) ownWork() work { return work{a.source, a.cell.Epoch()} }

// refuseFormer refuses a command that a handler from before a restore sends
// through an App that was opened after it. The Cell of that App is current, so
// nothing else tells them apart.
func (a *App) refuseFormer(ctx context.Context) error {
	if from := a.workIn(ctx); from.epoch != "" && from != a.ownWork() {
		return emission.Restored()
	}
	return nil
}

// epochState writes state that comes from one epoch. The Cell refuses it after a
// restore, and undecided tells the caller.
type epochState struct {
	Cell
	epoch string
}

func (c epochState) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	r.SetSourceEpoch(c.epoch)
	return c.Cell.ApplyState(ctx, r)
}

func (c epochState) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	r.SetSourceEpoch(c.epoch)
	return c.Cell.ChangeTimer(ctx, r)
}

// stateIn returns the Cell for state that ctx writes: under the epoch of its
// work, or else under the one of this App.
func (a *App) stateIn(ctx context.Context) epochState {
	return epochState{a.cell, cmp.Or(a.workIn(ctx).epoch, a.cell.Epoch())}
}

// underContract sends decisions under the contract. When the Cell has a later
// version of it, it sends them again: a decision depends on the stream's version,
// which the Cell compares too, and on the rules of this release, which do not
// change. The Cell belongs to one epoch, so they never get to another one, where
// the stream can have other events at that version.
func underContract[R any](ctx context.Context, a *App, decisions []*v.CommitDecisionRequest, send func() (R, error)) (R, error) {
	var none R
	var view *emissionView
	if len(decisions) > 0 {
		a.present(ctx)
	}
	for changes := 0; ; changes++ {
		var err error
		if view, err = a.emissionNow(ctx); err != nil {
			return none, err
		}
		a.useLists(ctx, view)
		opened, err := a.openEvents(ctx, view, decisions)
		if emission.IsRefused(err) {
			err = view.because(err, decisions)
		}
		if err != nil {
			return none, err
		}
		view = opened
		for _, d := range decisions {
			d.SetEmission(view.permits[d.GetStreamType()])
		}
		out, err := send()
		if !emission.IsChanged(err) && !emission.IsRefused(err) || changes == maxContractChanges {
			return out, err
		}
		next := view
		if emission.IsChanged(err) || a.emitted.latest.Load() != view || time.Since(view.read) >= emissionRetry {
			var readErr error
			if next, readErr = a.readEmission(ctx, view); readErr != nil {
				return none, readErr
			}
		}
		if next.version == view.version {
			return none, next.because(err, decisions)
		}
	}
}

// because returns the reason for a refusal that this release can explain
// better than the Cell.
func (e *emissionView) because(err error, decisions []*v.CommitDecisionRequest) error {
	for _, d := range decisions {
		if reason := e.refused[d.GetStreamType()]; reason != nil {
			return reason
		}
	}
	return err
}

// permitWork returns the contract to pull work under. It is an error to pull
// while this release upcasts an event in another way than the contract says:
// the work belongs to workers of the release that does.
func (r *reactor) permitWork(ctx context.Context) (*emissionView, *v.EmissionPermit, error) {
	a := r.app
	view, err := a.emissionNow(ctx)
	if err != nil {
		return nil, nil, err
	}
	other := func() error {
		for typ := range r.handlers {
			if err := emission.SameEvents(view.contract, view.declared, typ); err != nil {
				return err
			}
		}
		return nil
	}
	err = other()
	if err != nil && time.Since(view.read) >= emissionRetry {
		if view, err = a.readEmission(ctx, view); err != nil {
			return nil, nil, err
		}
		err = other()
	}
	return view, v.EmissionPermit_builder{SourceEpoch: a.cell.Epoch(), Version: view.version}.Build(), err
}

// UpcastOption says which event cases an upcaster changes.
type UpcastOption[E proto.Message] func(*UpcastOptions[E])

// UpcastOptions is what the options of an upcaster configure. Its fields are
// urdr's.
type UpcastOptions[E proto.Message] struct{ becomes map[int32][]int32 }

// WithSameCases declares that an upcaster changes only the content of events.
// Pass it by name.
func WithSameCases[E proto.Message](o *UpcastOptions[E]) {
	if o.becomes == nil {
		o.becomes = map[int32][]int32{}
	}
}

// WithCaseChange declares that an upcaster can turn the case that from returns
// into the one that to returns. With it, a case that no option names keeps its
// case. An event that the upcaster changes in another way fails to decode.
func WithCaseChange[E, From, To proto.Message](from func(E) From, to func(E) To) UpcastOption[E] {
	oneof := unionOf(descriptorOf[E]())
	a, b := int32(selectedCase(oneof, from).Number()), int32(selectedCase(oneof, to).Number())
	return func(o *UpcastOptions[E]) {
		WithSameCases(o)
		if len(o.becomes[a]) == 0 {
			o.becomes[a] = []int32{a}
		}
		if !slices.Contains(o.becomes[a], b) {
			o.becomes[a] = append(o.becomes[a], b)
		}
	}
}

// WithRequiredProcessing makes the required handlers of a View or an Action part of the
// emission contract: the Cell stores an event of their cases only while they
// are registered, so that no release can leave the work out. The obligation
// stays when a later release has no such handler, until ops.BeginEmissionChange
// ends it with ops.WithEndedProcessing.
//
// A handler that is new for a stream type with events needs an operation too.
// Until then, no event of a case that the Cell has not stored before is stored.
func WithRequiredProcessing() GroupOption { return func(r *reactor) { r.required = true } }
