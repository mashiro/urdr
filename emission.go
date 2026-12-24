package urdr

import (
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
		t.Cases = append(t.Cases, v.EmissionCase_builder{Number: n, Name: string(fields.Get(i).Name()), Becomes: s.rules.becomes[n]}.Build())
	}
	return t.Build()
}

// declared is the part of the emission contract that this App knows.
func (a *App) declared() (*v.EmissionContract, error) {
	c := new(v.EmissionContract)
	for _, declare := range a.emits {
		c.SetTypes(append(c.GetTypes(), declare()))
	}
	for _, r := range a.reactors {
		if !r.required {
			continue
		}
		for _, h := range r.contract.GetHandlers() {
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
	epoch    string
	version  uint64
	contract *v.EmissionContract
	declared *v.EmissionContract
	permits  map[string]*v.EmissionPermit
	// refused tells why this release cannot write a stream type.
	refused map[string]error
	read    time.Time
	// cache keeps what this App has read of the epoch.
	cache *stateCache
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
	epoch, state, contract := current.GetSourceEpoch(), current.GetState(), current.GetContract()
	refused := emission.Refusals(contract, declared)
	if len(refused) > 0 || len(emission.Missing(contract, declared)) > 0 {
		out, err := a.cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: epoch, Declared: declared}.Build())
		switch {
		case err == nil:
			state, contract = out.GetState(), out.GetContract()
			refused = emission.Refusals(contract, declared)
		case !emission.IsClosed(err):
			return nil, err
		}
	}
	cache := a.cache.Load()
	if cache != nil && cache.epoch != epoch {
		// The Cell was restored. The streams may have other events now.
		cache = newStateCache(a.cacheLimit, epoch)
		a.cache.Store(cache)
	}
	view := &emissionView{epoch: epoch, version: state.GetVersion(), contract: contract, declared: declared,
		permits: emission.Permits(epoch, state, declared), refused: refused, read: time.Now(), cache: cache}
	a.emitted.latest.Store(view)
	return view, nil
}

// missing returns what this release cannot do before an operation, or nil.
func (e *emissionView) missing() error {
	var errs []error
	for _, typ := range slices.Sorted(maps.Keys(e.refused)) {
		errs = append(errs, e.refused[typ])
	}
	if lacks := emission.Missing(e.contract, e.declared); len(lacks) > 0 {
		errs = append(errs, connect.Errorf(connect.CodeFailedPrecondition, "the emission contract of this Cell does not have %s", strings.Join(lacks, ", ")))
	}
	return errors.Join(errs...)
}

// CheckEmission returns what this release cannot do under the emission contract
// of the Cell, or nil. The commands of a stream type that it names fail with
// Unavailable, and its reactors do not take the events of a stream type that is
// upcast in another way. BeginEmissionChange makes the contract follow this
// release. Run it before a rollout to stop one that needs an operation.
func (a *App) CheckEmission(ctx context.Context) error {
	view, err := a.readEmission(ctx, a.emitted.latest.Load())
	if err != nil {
		return err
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
		slog.WarnContext(ctx, "urdr: this release needs a change of the emission contract; see App.BeginEmissionChange", "err", err)
	}
	return nil
}

// maxContractChanges bounds how often one commit follows a new contract.
const maxContractChanges = 8

// Keys of a context.
type (
	// readUnder holds the *emissionView whose epoch the reads belong to.
	readUnder struct{}
	// workFrom holds the epoch of a Cell that the work of ctx comes from. A
	// handler can also send commands to another Cell, which has its own.
	workFrom struct{ source string }
)

// work is where an event or a timer comes from. What is done because of it must
// not get into the Cell after a restore, which may not have the event. Without
// an epoch it is unknown, and nothing is refused. That is also so for an App
// that was opened after a restore that changed the source.
type work struct{ source, epoch string }

// in adds the work to ctx, for every App that was opened with its source.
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

// epochState writes state that comes from one epoch. The Cell refuses it after a
// restore, and App.stateError tells the caller.
type epochState struct {
	Cell
	epoch string
}

func (c epochState) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	r.SetSourceEpoch(c.epoch)
	return c.Cell.ApplyState(ctx, r)
}

// stateIn returns the Cell for state that ctx writes: under the epoch of its
// work, or else under the one that this App knows.
func (a *App) stateIn(ctx context.Context) (epochState, error) {
	if from := a.workIn(ctx); from.epoch != "" {
		return epochState{a.cell, from.epoch}, nil
	}
	view, err := a.emissionNow(ctx)
	if err != nil {
		return epochState{}, err
	}
	return epochState{a.cell, view.epoch}, nil
}

// stateError returns the error of a write to c. After a restore it first learns
// the new epoch, so that the caller can go on with it.
func (a *App) stateError(ctx context.Context, c epochState, err error) error {
	if !emission.IsRestored(err) {
		return err
	}
	if view := a.emitted.latest.Load(); view != nil && view.epoch == c.epoch {
		if _, err := a.readEmission(ctx, view); err != nil {
			return err
		}
	}
	return emission.Restored()
}

// keptIn returns the cache for the reads of ctx.
func (a *App) keptIn(ctx context.Context) *stateCache {
	if view, ok := ctx.Value(readUnder{}).(*emissionView); ok {
		return view.cache
	}
	return a.cache.Load()
}

// stillIn confirms that the Cell still has the epoch that the reads of ctx
// belong to. Only a replayed outcome needs it: the Cell compares the epoch of
// everything that it commits.
func (a *App) stillIn(ctx context.Context) error {
	view := ctx.Value(readUnder{}).(*emissionView)
	now, err := a.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil || now.GetSourceEpoch() == view.epoch {
		return err
	}
	if _, err := a.readEmission(ctx, view); err != nil {
		return err
	}
	return emission.Restored()
}

// underContract sends decisions that come from what the App read under view.
// When the Cell has a later version of the contract, it sends them again: a
// decision depends on the stream's version, which the Cell compares too, and on
// the rules of this release, which do not change. It never sends them to
// another epoch, where the stream can have other events at that version.
func underContract[R any](ctx context.Context, a *App, view *emissionView, decisions []*v.CommitDecisionRequest, send func() (R, error)) (R, error) {
	var none R
	for changes := 0; ; changes++ {
		latest, err := a.emissionNow(ctx)
		if err != nil {
			return none, err
		}
		if latest.epoch != view.epoch {
			return none, emission.Restored()
		}
		view = latest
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
		if next.epoch == view.epoch && next.version == view.version {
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
func (r *Reactor) permitWork(ctx context.Context) (*emissionView, *v.EmissionPermit, error) {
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
	return view, v.EmissionPermit_builder{SourceEpoch: view.epoch, Version: view.version}.Build(), err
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

// WithRequiredProcessing makes the handlers of a View or an Action part of the
// emission contract: the Cell stores an event of their cases only while they
// are registered, so that no release can leave the work out. The obligation
// stays when a later release has no such handler, until BeginEmissionChange
// ends it with WithEndedProcessing.
//
// A handler that is new for a stream type with events needs an operation too.
// Until then, no event of a case that the Cell has not stored before is stored.
func WithRequiredProcessing() ReactorOption { return func(r *Reactor) { r.required = true } }
