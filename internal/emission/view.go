package emission

import (
	"cmp"
	"context"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
)

// Lanes is what a switch of a View needs of the subscribers' lanes, in the
// transaction that also has the records of this package.
type Lanes interface {
	// Hold keeps the subscribers from getting another grant. A grant that is
	// out can still end. Neither Hold nor Cut may lose to workers that go on
	// all the time.
	Hold(names []string) error
	// Cut lets subscribers that a transaction before has held go on up to the
	// present end of every shard, and returns these ends. No grant of theirs
	// reaches beyond, also none that is out.
	Cut(names []string) ([]string, error)
	// Open ends a Hold or a Cut.
	Open(names []string) error
	// Starts returns the position after which a subscriber gets the events of
	// each shard, or nothing when it gets the first one.
	Starts(name string) ([]string, error)
	// ShardOf and ComparePositions are those of urdr.CellSetup.
	ShardOf(position string) (int, error)
	ComparePositions(a, b string) (int, bool)
}

const (
	viewKey     = "view/"
	switchKey   = "switch/"
	omissionKey = "omission/"
	// reservedKey holds a v.OmissionList.
	reservedKey = "reserved-omissions"
)

func readView(get Get, view string) (*v.ViewState, error) {
	state := new(v.ViewState)
	found, err := load(get, viewKey+view, state)
	if err != nil || !found {
		return nil, err
	}
	return state, nil
}

func saveView(tx Tx, state *v.ViewState) error { return save(tx, viewKey+state.GetView(), state) }

// switching says which switch keeps other changes of a View out.
func switching(state *v.ViewState) error {
	if id := state.GetOperationId(); id != "" {
		return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "the operation %q switches the View %q: complete or abort it first", id, state.GetView()), closedReason)
	}
	return nil
}

// viewBusy says why nothing may change what depends on a View now. Every
// transaction that starts a switch, adds a dependency or retires a generation
// asks it, and one that rules out an update asks switching. Each of them changes
// the state of the View. So two of them cannot miss each other.
func viewBusy(state *v.ViewState) error {
	if err := viewMoves(state); err != nil {
		return err
	}
	return erasing(state)
}

// viewMoves says what keeps an erasure out. Other erasures do not.
func viewMoves(state *v.ViewState) error {
	if err := switching(state); err != nil {
		return err
	}
	if ids := state.GetOmissions(); len(ids) > 0 {
		return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "the operation %q omits an update of the View %q: end it first", ids[0], state.GetView()), closedReason)
	}
	return nil
}

// erasing says which erasure keeps other changes of a View out.
func erasing(state *v.ViewState) error {
	if ids := state.GetErasures(); len(ids) > 0 {
		return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "the operation %q erases a stream in the View %q: end it first", ids[0], state.GetView()), closedReason)
	}
	return nil
}

// Accept checks a registration against the state of the tracked Views and keeps
// what it changes there. The Cell calls it in the transaction that registers the
// contract, after the lanes have a position. The registration is the first when
// a lane got its position in this transaction.
func Accept(tx Tx, r *v.StartSubscriberRequest, first bool) error {
	name, g, restored := r.GetSubscriber(), r.GetContract(), r.GetRestoredOmissions()
	if len(restored) > 0 && (g.GetGeneration() == "" || g.GetSkipLedger() == "") {
		return invalid("only a tracked View with omissions can restore exclusions")
	}
	if first && !r.GetFromNow() {
		if err := acceptDuring(tx, name, g); err != nil {
			return err
		}
	}
	if g.GetGeneration() != "" {
		return acceptGeneration(tx, name, g, restored, first)
	}
	for _, view := range waitsOf(g) {
		state, err := readView(tx.Get, view)
		if err != nil {
			return err
		}
		if state == nil {
			return cellstate.ViewNotStarted(name, view)
		}
		if slices.Contains(state.GetDependents(), name) {
			continue
		}
		if err := viewBusy(state); err != nil {
			return err
		}
		if err := covers(tx, state.GetServing(), name, view, g); err != nil {
			return err
		}
		starts, err := tx.Starts(name)
		if err != nil {
			return err
		}
		reached, err := startsBefore(tx, state.GetServing(), starts)
		if err != nil {
			return err
		}
		if !reached {
			return cellstate.Refused("%q starts before the View %q, whose generation %q has no evidence of these events", name, view, state.GetServing())
		}
		for _, o := range omissionsOf(state, state.GetServing()).GetLast() {
			if !notAfter(tx, o.GetPosition(), starts[o.GetShard()]) {
				return cellstate.Refused("%q starts before an event whose update the View %q omitted, and would wait for it forever", name, view)
			}
		}
		state.SetDependents(slices.Sorted(slices.Values(append(state.GetDependents(), name))))
		if err := saveView(tx, state); err != nil {
			return err
		}
	}
	return nil
}

func acceptGeneration(tx Tx, name string, g *v.GroupContract, restored []string, first bool) error {
	view, _, _ := cellstate.TrackedView(name)
	state, err := readView(tx.Get, view)
	if err != nil {
		return err
	}
	if slices.Contains(state.GetRetired(), name) {
		return cellstate.Refused("%q is retired: use a new generation", name)
	}
	// A generation from before the public one had a ledger can restart, but
	// not become public again.
	if first && state != nil && state.GetServing() != name {
		serving, err := tx.Group(state.GetServing())
		// Only a new generation can replace one whose contract is damaged.
		if err != nil && connect.CodeOf(err) != connect.CodeDataLoss {
			return err
		}
		if !keepsSkips(serving, g) {
			return cellstate.Refused("%q must keep the skip ledger of the public generation %q", name, state.GetServing())
		}
	}
	if state != nil && len(restored) == 0 {
		return nil
	}
	changed := state == nil
	if changed {
		state = v.ViewState_builder{View: view, Serving: name}.Build()
	}
	prev := -1
	for _, pos := range restored {
		j, err := tx.ShardOf(pos)
		if err != nil {
			return err
		}
		if j <= prev {
			return invalid("restored omissions must be in increasing shard order")
		}
		prev = j
		if !omitted(tx, state, name, j, pos) {
			continue
		}
		changed = true
	}
	if !changed {
		return nil
	}
	if err := switching(state); err != nil {
		return err
	}
	if name == state.GetServing() {
		if err := checkOmissions(tx, state, name); err != nil {
			return err
		}
	}
	return saveView(tx, state)
}

// keepsSkips tells whether a contract has the skip ledger of the one before it.
// Another ledger, even an empty one, hides the skips of the first.
func keepsSkips(from, to *v.GroupContract) bool {
	return from.GetSkipLedger() == "" || to.GetSkipLedger() == from.GetSkipLedger()
}

// waitsOf returns the Views that a contract waits for, without repetition.
func waitsOf(g *v.GroupContract) []string {
	var views []string
	for _, h := range g.GetHandlers() {
		for _, w := range h.GetWaits() {
			views = append(views, w.GetView())
		}
	}
	slices.Sort(views)
	return slices.Compact(views)
}

// needsPublic returns the handlers of a contract that wait until a generation of
// the View is public.
func needsPublic(g *v.GroupContract, view string) []*v.GroupHandler {
	var out []*v.GroupHandler
	for _, h := range g.GetHandlers() {
		if slices.ContainsFunc(h.GetWaits(), func(w *v.ViewWait) bool { return w.GetView() == view && w.GetPublic() }) {
			out = append(out, h)
		}
	}
	return out
}

// covers tells whether a generation applies every event for which a dependent
// waits. Only a handover changes the contracts, and asks again.
func covers(tx Tx, generation, name, view string, g *v.GroupContract) error {
	owner, err := tx.Group(generation)
	if err != nil {
		return err
	}
	if owner == nil {
		return cellstate.ViewNotStarted(name, view)
	}
	for _, h := range g.GetHandlers() {
		if !slices.ContainsFunc(h.GetWaits(), func(w *v.ViewWait) bool { return w.GetView() == view }) {
			continue
		}
		applies := slices.ContainsFunc(owner.GetHandlers(), func(o *v.GroupHandler) bool {
			return o.GetStreamType() == h.GetStreamType() && o.GetEventUnion() == h.GetEventUnion() &&
				!slices.ContainsFunc(h.GetCases(), func(c string) bool { return !slices.Contains(o.GetCases(), c) })
		})
		if !applies {
			return cellstate.Refused("the handler %q of %q waits for %q, which does not apply all of its events of the stream type %q", h.GetProcessingId(), name, generation, h.GetStreamType())
		}
	}
	return nil
}

// notAfter compares two positions of one shard, where nothing is before the
// first event.
func notAfter(tx Tx, a, b string) bool {
	if a == "" {
		return true
	}
	c, ok := tx.ComparePositions(a, b)
	return b != "" && ok && c <= 0
}

// startsBefore tells whether a subscriber gets every event after the positions.
func startsBefore(tx Tx, name string, positions []string) (bool, error) {
	starts, err := tx.Starts(name)
	if err != nil {
		return false, err
	}
	for j, start := range starts {
		if !notAfter(tx, start, positions[j]) {
			return false, nil
		}
	}
	return true, nil
}

// inherits tells whether a generation has or will have the evidence of every
// event that a dependent has not finished.
func inherits(tx Tx, generation, dependent string) (bool, error) {
	starts, err := tx.Starts(dependent)
	if err != nil {
		return false, err
	}
	if reached, err := startsBefore(tx, generation, starts); err != nil || reached {
		return reached, err
	}
	first, err := tx.Starts(generation)
	if err != nil {
		return false, err
	}
	return tx.Handled(dependent, first)
}

// ReadView returns the state of a View and an operation on it.
func (s *Service) ReadView(ctx context.Context, r *v.ReadViewRequest) (*v.ReadViewResponse, error) {
	_, epoch := s.store.Identity()
	out := new(v.ReadViewResponse)
	err := s.store.Read(ctx, func(get Get) error {
		out = v.ReadViewResponse_builder{SourceEpoch: epoch}.Build()
		state, err := readView(get, r.GetView())
		if err != nil {
			return err
		}
		if state != nil {
			out.SetState(state)
		}
		if r.GetOperationId() == "" {
			return nil
		}
		op := new(v.ViewSwitch)
		found, err := load(get, switchKey+r.GetOperationId(), op)
		if found && op.GetView() == r.GetView() {
			out.SetOperation(op)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func cutOf(ends []string) []*v.EmissionCut {
	cut := make([]*v.EmissionCut, len(ends))
	for j, p := range ends {
		cut[j] = v.EmissionCut_builder{Shard: int32(j), Position: p}.Build()
	}
	return cut
}

func endsOf(cut []*v.EmissionCut) []string {
	ends := make([]string, len(cut))
	for _, c := range cut {
		ends[c.GetShard()] = c.GetPosition()
	}
	return ends
}

func isView(name, view string) bool {
	of, _, ok := cellstate.TrackedView(name)
	return ok && of == view
}

// BeginViewSwitch closes what depends on the public generation and then finds
// the cut. The two are apart, because an event of a slow writer can come after
// the first one, but not after the second.
func (s *Service) BeginViewSwitch(ctx context.Context, r *v.BeginViewSwitchRequest) (*v.BeginViewSwitchResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(r.GetOperationId()) || r.GetFrom() == r.GetTo() || !isView(r.GetFrom(), r.GetView()) || !isView(r.GetTo(), r.GetView()) {
		return nil, invalid("a switch needs an ID and two generations of one View")
	}
	op := new(v.ViewSwitch)
	err := s.store.Update(ctx, func(tx Tx) error {
		proto.Reset(op)
		found, err := s.begunSwitch(tx, r, op)
		if err != nil || found {
			return err
		}
		return s.closeView(tx, r, op)
	})
	if err != nil {
		return nil, err
	}
	if op.GetStage() == v.ViewSwitch_STAGE_CLOSING {
		op, err = s.switchStage(ctx, v.EmissionStage_builder{SourceEpoch: r.GetSourceEpoch(), OperationId: op.GetId(), Number: op.GetNumber(), Actor: r.GetActor()}.Build(), cutView)
		if err != nil {
			return nil, err
		}
	}
	return v.BeginViewSwitchResponse_builder{Operation: op}.Build(), nil
}

// begunSwitch reads the operation if it exists. The ID never means another one.
func (s *Service) begunSwitch(tx Tx, r *v.BeginViewSwitchRequest, op *v.ViewSwitch) (bool, error) {
	// Every transaction reads the state first, so that they can lock it.
	if _, _, err := current(tx.Get); err != nil {
		return false, err
	}
	found, err := load(tx.Get, switchKey+r.GetOperationId(), op)
	if err != nil {
		return false, err
	}
	if found {
		if op.GetView() != r.GetView() || op.GetFrom() != r.GetFrom() || op.GetTo() != r.GetTo() || op.GetRebuild() != r.GetRebuild() {
			return false, conflict("the operation %q started with other generations: use another ID", r.GetOperationId())
		}
		return true, nil
	}
	for _, key := range []string{operationKey, erasureKey} {
		if other, err := tx.Get(key + r.GetOperationId()); err != nil {
			return false, err
		} else if other != nil {
			return false, conflict("the operation %q did something else: use another ID", r.GetOperationId())
		}
	}
	return false, nil
}

func (s *Service) closeView(tx Tx, r *v.BeginViewSwitchRequest, op *v.ViewSwitch) error {
	if err := tx.Stop(); err != nil {
		return err
	}
	state, contract, err := current(tx.Get)
	if err != nil {
		return err
	}
	if id := state.GetOperationId(); id != "" {
		return conflict("the operation %q runs in this Cell: complete or abort it first", id)
	}
	view, err := readView(tx.Get, r.GetView())
	if err != nil {
		return err
	}
	if view.GetServing() != r.GetFrom() {
		return conflict("%q is not the generation that the Cell serves of the View %q, but %q is", r.GetFrom(), r.GetView(), view.GetServing())
	}
	if slices.Contains(view.GetRetired(), r.GetTo()) {
		return conflict("%q is retired: use a new generation", r.GetTo())
	}
	if slices.Contains(view.GetVoid(), r.GetTo()) {
		return conflict("an erasure made %q useless: use a new generation", r.GetTo())
	}
	if !r.GetRebuild() && slices.Contains(view.GetVoid(), r.GetFrom()) {
		return conflict("an erasure made %q useless: use ops.BeginRebuild", r.GetFrom())
	}
	if err := viewBusy(view); err != nil {
		return err
	}
	to, err := tx.Group(r.GetTo())
	if err != nil {
		return err
	}
	if to == nil {
		return conflict("%q has not started: run Migrate first", r.GetTo())
	}
	from, err := tx.Group(r.GetFrom())
	if err != nil && (!r.GetRebuild() || connect.CodeOf(err) != connect.CodeDataLoss) {
		return err
	}
	if !keepsSkips(from, to) {
		return conflict("%q does not have the skip ledger of %q: use a new generation with it", r.GetTo(), r.GetFrom())
	}
	number := max(state.GetOperationNumber(), r.GetAfterNumber()) + 1
	_, epoch := s.store.Identity()
	proto.Merge(op, v.ViewSwitch_builder{Id: r.GetOperationId(), Number: number, Stage: v.ViewSwitch_STAGE_CLOSING, View: r.GetView(), From: r.GetFrom(), To: r.GetTo(),
		FromGeneration: from.GetGeneration(), ToGeneration: to.GetGeneration(), Rebuild: r.GetRebuild(), Epoch: epoch, BegunAt: timestamppb.Now()}.Build())
	if err := checkOmissions(tx, view, r.GetTo()); err != nil {
		return err
	}
	closed := new(plan)
	dependents, err := shutDependents(tx, contract, view, closed)
	if err != nil {
		return err
	}
	for _, name := range view.GetDependents() {
		g, err := tx.Group(name)
		if err != nil {
			return err
		}
		if err := covers(tx, r.GetTo(), name, r.GetView(), g); err != nil {
			return err
		}
	}
	op.SetDependents(dependents)
	op.SetClosed(closed.closed)
	hold := []string{r.GetFrom(), r.GetTo()}
	if r.GetRebuild() {
		hold = append(hold, op.GetDependents()...)
	}
	if err := tx.Hold(hold); err != nil {
		return err
	}
	view.SetOperationId(op.GetId())
	if err := saveView(tx, view); err != nil {
		return err
	}
	if err := save(tx, switchKey+op.GetId(), op); err != nil {
		return err
	}
	if err := recordSwitch(tx, op, v.RunningOperation_STAGE_UNSPECIFIED, r.GetActor()); err != nil {
		return err
	}
	return install(tx, v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(), Closed: op.GetClosed(),
		OperationNumber: number, OperationId: op.GetId()}.Build())
}

// becomes tells whether the contract lets anybody store an event that is one of
// the cases when it is read.
func becomes(t *v.EmissionType, cases []string) bool {
	return slices.ContainsFunc(t.GetCases(), func(c *v.EmissionCase) bool {
		return slices.ContainsFunc(reaches(t, c), func(name string) bool { return slices.Contains(cases, name) })
	})
}

func cutView(tx Tx, op *v.ViewSwitch) error {
	if op.GetStage() != v.ViewSwitch_STAGE_CLOSING {
		return nil
	}
	last, err := tx.Ends()
	if err != nil {
		return err
	}
	apply := []string{op.GetFrom(), op.GetTo()}
	if op.GetRebuild() {
		apply = apply[1:]
	}
	cut, err := tx.Cut(apply)
	if err != nil {
		return err
	}
	op.SetLastDependent(cutOf(last))
	op.SetCut(cutOf(cut))
	op.SetStage(v.ViewSwitch_STAGE_CUT)
	return save(tx, switchKey+op.GetId(), op)
}

// switchStage is stage for a switch.
func (s *Service) switchStage(ctx context.Context, at *v.EmissionStage, fn func(Tx, *v.ViewSwitch) error) (*v.ViewSwitch, error) {
	if err := s.checkEpoch(at.GetSourceEpoch()); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(at.GetOperationId()) {
		return nil, invalid("an operation needs an ID")
	}
	op := new(v.ViewSwitch)
	err := s.store.Update(ctx, func(tx Tx) error {
		proto.Reset(op)
		if _, _, err := current(tx.Get); err != nil {
			return err
		}
		found, err := load(tx.Get, switchKey+at.GetOperationId(), op)
		if err != nil {
			return err
		}
		if !found || op.GetNumber() != at.GetNumber() {
			return conflict("there is no switch %q with the number %d", at.GetOperationId(), at.GetNumber())
		}
		before := SwitchStage(op)
		if err := fn(tx, op); err != nil {
			return err
		}
		return recordSwitch(tx, op, before, at.GetActor())
	})
	if err != nil {
		return nil, err
	}
	return op, nil
}

func (s *Service) sameHistory(op *v.ViewSwitch) error {
	if _, now := s.store.Identity(); op.GetEpoch() != now {
		return conflict("the Cell was restored since the switch %q began: abort it", op.GetId())
	}
	return nil
}

// PrepareViewSwitch confirms once that nothing up to the cut is left. It stays
// so: the generations stop there, and what follows does not depend on them.
func (s *Service) PrepareViewSwitch(ctx context.Context, r *v.PrepareViewSwitchRequest) (*v.PrepareViewSwitchResponse, error) {
	op, err := s.switchStage(ctx, r.GetStage(), func(tx Tx, op *v.ViewSwitch) error {
		switch op.GetStage() {
		case v.ViewSwitch_STAGE_PREPARED, v.ViewSwitch_STAGE_ACTIVATED, v.ViewSwitch_STAGE_ABORTED:
			return nil
		case v.ViewSwitch_STAGE_CUT:
		case v.ViewSwitch_STAGE_UNSPECIFIED, v.ViewSwitch_STAGE_CLOSING:
			return conflict("the switch %q has no cut yet: begin it again", op.GetId())
		}
		if err := s.sameHistory(op); err != nil {
			return err
		}
		if err := prepared(tx, op); err != nil {
			return err
		}
		op.SetStage(v.ViewSwitch_STAGE_PREPARED)
		return save(tx, switchKey+op.GetId(), op)
	})
	if err != nil {
		return nil, err
	}
	return v.PrepareViewSwitchResponse_builder{Operation: op}.Build(), nil
}

func prepared(tx Tx, op *v.ViewSwitch) error {
	done := func(name, generation string, through []*v.EmissionCut) error {
		g, err := tx.Group(name)
		if err != nil {
			return err
		}
		if generation != "" && g.GetGeneration() != generation {
			return conflict("%q is another generation than the switch %q began with: abort it", name, op.GetId())
		}
		ok, err := tx.Handled(name, endsOf(through))
		if err == nil && !ok {
			err = behind(name, op)
		}
		return err
	}
	if err := done(op.GetTo(), op.GetToGeneration(), op.GetCut()); err != nil {
		return err
	}
	if op.GetRebuild() {
		return takesOver(tx, op)
	}
	if err := done(op.GetFrom(), op.GetFromGeneration(), op.GetCut()); err != nil {
		if old, lookup := outdated(tx, op.GetFrom()); lookup != nil || !old {
			return cmp.Or(lookup, err)
		}
		return conflict("%q never gets the rest of its events, because the upcaster of a stream type has another version now: replace it with a rebuild", op.GetFrom())
	}
	for _, name := range op.GetDependents() {
		if err := done(name, "", op.GetLastDependent()); err != nil {
			return err
		}
	}
	return nil
}

func behind(name string, op *v.ViewSwitch) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition,
		"%q has not handled every event before the switch %q, or it has a parked stream on a shard with such an event, even if a later event parked it", name, op.GetId()), drainingReason)
}

// takesOver tells whether the rebuilt generation can stand in for the lost one.
// The dependents are stopped, so waiting does not help.
func takesOver(tx Tx, op *v.ViewSwitch) error {
	_, contract, err := current(tx.Get)
	if err != nil {
		return err
	}
	from, err := tx.Group(op.GetFrom())
	if err != nil && connect.CodeOf(err) != connect.CodeDataLoss {
		return err
	}
	to, err := tx.Group(op.GetTo())
	if err != nil {
		return err
	}
	for _, name := range op.GetDependents() {
		done, err := tx.Handled(name, endsOf(op.GetCut()))
		if err != nil {
			return err
		}
		if done {
			continue
		}
		if !sameWorkApplied(contract, from, to) {
			return conflict("%q still has events that need the lost generation %q, and %q has another contract: rebuild it with the same handlers", name, op.GetFrom(), op.GetTo())
		}
		if ok, err := inherits(tx, op.GetTo(), name); err != nil {
			return err
		} else if !ok {
			return conflict("%q still has events from before the start of %q: rebuild it from the beginning", name, op.GetTo())
		}
	}
	return nil
}

// outdated tells whether a generation converts events with an upcaster that the
// Cell no longer has, so that its workers get none.
func outdated(tx Tx, name string) (bool, error) {
	_, contract, err := current(tx.Get)
	if err != nil {
		return false, err
	}
	g, err := tx.Group(name)
	return slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool {
		t := find(contract, h.GetStreamType())
		return t != nil && t.GetConversion() != h.GetConversion()
	}), err
}

// sameWorkApplied compares two contracts apart from the place of their data. The
// first one counts as if it had the present upcasters, because nobody can apply
// events with former ones any more.
func sameWorkApplied(contract *v.EmissionContract, a, b *v.GroupContract) bool {
	if a == nil || b == nil {
		return false
	}
	a, b = proto.CloneOf(a), proto.CloneOf(b)
	a.SetGeneration("")
	b.SetGeneration("")
	for _, h := range a.GetHandlers() {
		if t := find(contract, h.GetStreamType()); t != nil {
			h.SetConversion(t.GetConversion())
		}
	}
	return cellstate.ContractID(a) == cellstate.ContractID(b)
}

// ActivateViewSwitch makes the new generation the serving one. The caller has
// read the committed publication.
func (s *Service) ActivateViewSwitch(ctx context.Context, r *v.ActivateViewSwitchRequest) (*v.ActivateViewSwitchResponse, error) {
	op, err := s.endSwitch(ctx, r.GetStage(), v.ViewSwitch_STAGE_ACTIVATED)
	if err != nil {
		return nil, err
	}
	return v.ActivateViewSwitchResponse_builder{Operation: op}.Build(), nil
}

// AbortViewSwitch leaves the former generation the serving one. The caller has
// read the committed abort.
func (s *Service) AbortViewSwitch(ctx context.Context, r *v.AbortViewSwitchRequest) (*v.AbortViewSwitchResponse, error) {
	op, err := s.endSwitch(ctx, r.GetStage(), v.ViewSwitch_STAGE_ABORTED)
	if err != nil {
		return nil, err
	}
	return v.AbortViewSwitchResponse_builder{Operation: op}.Build(), nil
}

func (s *Service) endSwitch(ctx context.Context, at *v.EmissionStage, last v.ViewSwitch_Stage) (*v.ViewSwitch, error) {
	return s.switchStage(ctx, at, func(tx Tx, op *v.ViewSwitch) error {
		if op.GetStage() == last {
			return nil // The answer got lost.
		}
		if op.GetStage() == v.ViewSwitch_STAGE_ACTIVATED || op.GetStage() == v.ViewSwitch_STAGE_ABORTED {
			return conflict("the switch %q has already ended", op.GetId())
		}
		state, _, err := current(tx.Get)
		if err != nil {
			return err
		}
		view, err := readView(tx.Get, op.GetView())
		if err != nil {
			return err
		}
		if state.GetOperationId() != op.GetId() || view.GetOperationId() != op.GetId() {
			return damaged(switchKey + op.GetId())
		}
		open := []string{op.GetFrom(), op.GetTo()}
		if op.GetRebuild() {
			open = append(open, op.GetDependents()...)
		}
		if last == v.ViewSwitch_STAGE_ACTIVATED {
			if op.GetStage() != v.ViewSwitch_STAGE_PREPARED {
				return conflict("the switch %q is not prepared", op.GetId())
			}
			if err := s.sameHistory(op); err != nil {
				return err
			}
			view.SetServing(op.GetTo())
			if op.GetRebuild() {
				view.SetRetired(append(view.GetRetired(), op.GetFrom()))
				open = open[1:] // Its evidence is lost, so it never goes on.
			}
		}
		// The switch did not stop these, so its end does not let them go on.
		open = slices.DeleteFunc(open, func(name string) bool { return slices.Contains(view.GetVoid(), name) })
		view.SetOperationId("")
		if err := tx.Open(open); err != nil {
			return err
		}
		if err := saveView(tx, view); err != nil {
			return err
		}
		op.SetStage(last)
		if err := save(tx, switchKey+op.GetId(), op); err != nil {
			return err
		}
		return install(tx, v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(), OperationNumber: state.GetOperationNumber()}.Build())
	})
}

// RetireView ends a generation that nothing needs any more.
func (s *Service) RetireView(ctx context.Context, r *v.RetireViewRequest) (*v.RetireViewResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	name := r.GetSubscriber()
	if !isView(name, r.GetView()) {
		return nil, invalid("%q is no generation of the View %q", name, r.GetView())
	}
	err := s.store.Update(ctx, func(tx Tx) error {
		if _, _, err := current(tx.Get); err != nil {
			return err
		}
		view, err := readView(tx.Get, r.GetView())
		if err != nil {
			return err
		}
		if slices.Contains(view.GetRetired(), name) {
			return nil
		}
		if view == nil {
			return conflict("no generation of the View %q has started", r.GetView())
		}
		if g, err := tx.Group(name); err != nil && connect.CodeOf(err) != connect.CodeDataLoss {
			return err
		} else if err == nil && g == nil {
			return connect.Errorf(connect.CodeNotFound, "%q has never started", name)
		}
		if view.GetServing() == name {
			return conflict("%q is the generation that the Cell serves of the View %q: switch to another one first", name, r.GetView())
		}
		if err := viewBusy(view); err != nil {
			return err
		}
		for _, dependent := range view.GetDependents() {
			if ok, err := inherits(tx, view.GetServing(), dependent); err != nil {
				return err
			} else if !ok {
				return conflict("%q still has events for which only an older generation than %q has evidence", dependent, view.GetServing())
			}
		}
		if err := tx.Hold([]string{name}); err != nil {
			return err
		}
		view.SetRetired(append(view.GetRetired(), name))
		return saveView(tx, view)
	})
	if err != nil {
		return nil, err
	}
	return new(v.RetireViewResponse), nil
}

// ReserveOmission reserves the right to rule out one update.
func (s *Service) ReserveOmission(ctx context.Context, r *v.ReserveOmissionRequest) (*v.ReserveOmissionResponse, error) {
	want := v.ViewOmission_builder{OperationId: r.GetOperationId(), Subscriber: r.GetSubscriber(), Generation: r.GetGeneration(), Position: r.GetPosition(), Stage: v.ViewOmission_STAGE_RESERVED}.Build()
	out, err := s.omission(ctx, r.GetSourceEpoch(), want, func(tx Tx, shard int, view *v.ViewState, stored *v.ViewOmission) error {
		if stored != nil {
			return nil // Also after its end. The caller reads the stage.
		}
		if err := cmp.Or(switching(view), erasing(view)); err != nil {
			return err
		}
		if view.GetServing() != want.GetSubscriber() {
			return conflict("%q is not the generation that the Cell serves of the View %q", want.GetSubscriber(), want.GetView())
		}
		g, err := tx.Group(want.GetSubscriber())
		if err != nil {
			return err
		}
		if g == nil || g.GetGeneration() != want.GetGeneration() {
			return conflict("%q is registered under another generation ID", want.GetSubscriber())
		}
		through := make([]string, shard+1)
		through[shard] = want.GetPosition()
		if err := dependentsHandled(tx, view, through); err != nil {
			return err
		}
		view.SetOmissions(append(view.GetOmissions(), want.GetOperationId()))
		if err := saveView(tx, view); err != nil {
			return err
		}
		if err := setReserved(tx, want.GetOperationId(), true); err != nil {
			return err
		}
		want.SetBegunAt(timestamppb.Now())
		return save(tx, omissionKey+want.GetOperationId(), want)
	})
	if err != nil {
		return nil, err
	}
	return v.ReserveOmissionResponse_builder{Omission: out}.Build(), nil
}

// ReleaseOmission ends a reservation, or rules out one that never began.
func (s *Service) ReleaseOmission(ctx context.Context, r *v.ReleaseOmissionRequest) (*v.ReleaseOmissionResponse, error) {
	last := v.ViewOmission_STAGE_ABORTED
	if r.GetCompleted() {
		last = v.ViewOmission_STAGE_COMPLETED
	}
	want := v.ViewOmission_builder{OperationId: r.GetOperationId(), Subscriber: r.GetSubscriber(), Generation: r.GetGeneration(), Position: r.GetPosition(), Stage: last}.Build()
	out, err := s.omission(ctx, r.GetSourceEpoch(), want, func(tx Tx, shard int, view *v.ViewState, stored *v.ViewOmission) error {
		switch {
		case stored.GetStage() == last:
			return nil
		case stored == nil && r.GetCompleted():
			return conflict("the operation %q has reserved no omission", want.GetOperationId())
		case stored != nil && stored.GetStage() != v.ViewOmission_STAGE_RESERVED:
			return conflict("the omission %q has already ended", want.GetOperationId())
		}
		if stored != nil {
			view.SetOmissions(slices.DeleteFunc(view.GetOmissions(), func(id string) bool { return id == want.GetOperationId() }))
			if r.GetCompleted() {
				omitted(tx, view, want.GetSubscriber(), shard, want.GetPosition())
			}
			if err := saveView(tx, view); err != nil {
				return err
			}
			if err := setReserved(tx, want.GetOperationId(), false); err != nil {
				return err
			}
			want.SetBegunAt(stored.GetBegunAt())
		}
		return save(tx, omissionKey+want.GetOperationId(), want)
	})
	if err != nil {
		return nil, err
	}
	return v.ReleaseOmissionResponse_builder{Omission: out}.Build(), nil
}

// setReserved keeps the list for ReadOperations, because storage finds a record
// only by its ID.
func setReserved(tx Tx, id string, reserved bool) error {
	list := new(v.OmissionList)
	if _, err := load(tx.Get, reservedKey, list); err != nil {
		return err
	}
	ids := list.GetOperationIds()
	if reserved {
		ids = append(ids, id)
	} else {
		ids = slices.DeleteFunc(ids, func(other string) bool { return other == id })
	}
	list.SetOperationIds(ids)
	return save(tx, reservedKey, list)
}

// omissionsOf returns what a generation omitted, or nil.
func omissionsOf(view *v.ViewState, name string) *v.ViewOmissions {
	for _, o := range view.GetOmitted() {
		if o.GetSubscriber() == name {
			return o
		}
	}
	return nil
}

// checkOmissions prevents publication from stranding an existing dependent.
func checkOmissions(tx Tx, view *v.ViewState, name string) error {
	var through []string
	for _, cut := range omissionsOf(view, name).GetLast() {
		j, err := tx.ShardOf(cut.GetPosition())
		if err != nil || j != int(cut.GetShard()) {
			return connect.NewError(connect.CodeDataLoss, "invalid position of a View omission")
		}
		if j >= len(through) {
			through = append(through, make([]string, j+1-len(through))...)
		}
		through[j] = cut.GetPosition()
	}
	if len(through) == 0 {
		return nil
	}
	return dependentsHandled(tx, view, through)
}

func dependentsHandled(tx Tx, view *v.ViewState, through []string) error {
	for _, name := range view.GetDependents() {
		done, err := tx.Handled(name, through)
		if err != nil {
			return err
		}
		if !done {
			return conflict("%q depends on the View %q and is not done with the event, or has a parked stream on its shard", name, view.GetView())
		}
	}
	return nil
}

// omitted reports whether the last omitted position on a shard advanced.
func omitted(tx Tx, view *v.ViewState, name string, shard int, position string) bool {
	of := omissionsOf(view, name)
	if of == nil {
		of = v.ViewOmissions_builder{Subscriber: name}.Build()
		view.SetOmitted(append(view.GetOmitted(), of))
	}
	for _, o := range of.GetLast() {
		if int(o.GetShard()) == shard {
			if notAfter(tx, position, o.GetPosition()) {
				return false
			}
			o.SetPosition(position)
			return true
		}
	}
	of.SetLast(append(of.GetLast(), v.EmissionCut_builder{Shard: int32(shard), Position: position}.Build()))
	return true
}

// omission runs fn with the state of the View and the stored omission, or nil.
// It returns what is stored then.
func (s *Service) omission(ctx context.Context, epoch string, want *v.ViewOmission, fn func(tx Tx, shard int, view *v.ViewState, stored *v.ViewOmission) error) (*v.ViewOmission, error) {
	if err := s.checkEpoch(epoch); err != nil {
		return nil, err
	}
	name, _, ok := cellstate.TrackedView(want.GetSubscriber())
	if !ok || !cellatomic.ValidName(want.GetOperationId()) || !cellatomic.ValidName(want.GetGeneration()) {
		return nil, invalid("an omission needs an ID and a generation of a tracked View")
	}
	want.SetView(name)
	var out *v.ViewOmission
	err := s.store.Update(ctx, func(tx Tx) error {
		if _, _, err := current(tx.Get); err != nil {
			return err
		}
		shard, err := tx.ShardOf(want.GetPosition())
		if err != nil {
			return err
		}
		view, err := readView(tx.Get, name)
		if err != nil {
			return err
		}
		if view == nil {
			return conflict("no generation of the View %q has started", name)
		}
		stored := new(v.ViewOmission)
		found, err := load(tx.Get, omissionKey+want.GetOperationId(), stored)
		if err != nil {
			return err
		}
		if found && (stored.GetSubscriber() != want.GetSubscriber() || stored.GetGeneration() != want.GetGeneration() || stored.GetPosition() != want.GetPosition()) {
			return conflict("the operation %q omits another update: use another ID", want.GetOperationId())
		}
		if !found {
			stored = nil
		}
		if err := fn(tx, shard, view, stored); err != nil {
			return err
		}
		out = new(v.ViewOmission)
		_, err = load(tx.Get, omissionKey+want.GetOperationId(), out)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
