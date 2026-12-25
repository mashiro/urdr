package emission

import (
	"cmp"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// Reasons tell the refusals apart, also across an RPC.
const (
	changedReason  = "EMISSION_CHANGED"
	closedReason   = cellatomic.ClosedReason
	refusedReason  = "EMISSION_REFUSED"
	drainingReason = "EMISSION_DRAINING"
	restoredReason = "EMISSION_RESTORED"
)

// Changed asks the client to read the contract again.
func Changed() error {
	return cellatomic.WithReason(connect.NewError(connect.CodeAborted, "the emission contract has changed"), changedReason)
}

// Restored tells a caller that the Cell has gone back to a backup since it
// read what its request comes from.
func Restored() error {
	return cellatomic.WithReason(connect.NewError(connect.CodeAborted, restored), restoredReason)
}

const restored = "the Cell was restored: read again what the call depends on before you repeat it"

// IsRestored reports whether the request comes from the former epoch.
func IsRestored(err error) bool { return cellatomic.HasReason(err, restoredReason) }

// CheckState refuses state that comes from another epoch than the one of the
// Cell. A client writes state again after Aborted, so the code is another one.
func CheckState(epoch string, r interface{ GetSourceEpoch() string }) error {
	if from := r.GetSourceEpoch(); from != "" && from != epoch {
		return cellatomic.WithReason(connect.NewError(connect.CodeFailedPrecondition, restored), restoredReason)
	}
	return nil
}

// IsChanged reports whether the client has to read the contract again.
func IsChanged(err error) bool {
	return connect.CodeOf(err) == connect.CodeAborted && cellatomic.HasReason(err, changedReason)
}

func closed(what string) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "%s is closed while the emission contract changes", what), closedReason)
}

// IsClosed reports whether an operation has closed what the client asked for.
func IsClosed(err error) bool {
	return connect.CodeOf(err) == connect.CodeUnavailable && cellatomic.HasReason(err, closedReason)
}

// Refused tells a client that it does not follow the contract. The request may
// be right for another release, so it is not a decision about the command.
func Refused(format string, args ...any) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, format, args...), refusedReason)
}

// IsRefused reports whether this release cannot follow the contract.
func IsRefused(err error) bool {
	return connect.CodeOf(err) == connect.CodeUnavailable && cellatomic.HasReason(err, refusedReason)
}

// draining includes the later events, because a Cell does not tell for which
// event a stream is parked.
func draining(name string, op *v.EmissionOperation) error {
	var types []string
	for _, c := range op.GetClosed() {
		types = append(types, c.GetStreamType())
	}
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition,
		"%q has not handled every event before the change %q, or it has a parked stream on a shard with such an event, even if a later event parked it. The change keeps events of %s closed: a handler that stores those can go on only after the change is aborted",
		name, op.GetId(), strings.Join(types, ", ")), drainingReason)
}

// IsDraining reports whether an operation waits for a View or an Action.
func IsDraining(err error) bool {
	return connect.CodeOf(err) == connect.CodeFailedPrecondition && cellatomic.HasReason(err, drainingReason)
}

// Definition answers for one version of the contract. It never changes.
type Definition struct {
	State      *v.EmissionState
	Contract   *v.EmissionContract
	types      map[string]*typeRules
	namespaces map[string]bool
	closed     map[string]bool
	generation map[string]uint64
	lists      map[string]string
}

type typeRules struct {
	// governed is unset for a stream type that only the running operation adds.
	governed bool
	rules    string
	cases    map[int32]string
	claims   map[string]bool
	// lists has the version of the rule for each list.
	lists     map[string]string
	allClosed bool
	closed    map[int32]bool
	// ownerless names the work that nobody can do for a case.
	ownerless map[int32]string
}

// Compile prepares a stored version for the checks of every write.
func Compile(state *v.EmissionState, contract *v.EmissionContract) *Definition {
	d := &Definition{State: state, Contract: contract, types: map[string]*typeRules{},
		namespaces: map[string]bool{}, closed: map[string]bool{}, generation: map[string]uint64{}, lists: map[string]string{}}
	for _, t := range contract.GetTypes() {
		r := &typeRules{governed: true, rules: Rules(t), cases: map[int32]string{}, claims: map[string]bool{}, lists: map[string]string{}, closed: map[int32]bool{}, ownerless: map[int32]string{}}
		for _, c := range t.GetCases() {
			r.cases[c.GetNumber()] = c.GetName()
		}
		for _, c := range t.GetClaims() {
			d.namespaces[c.GetNamespace()] = true
			if c.GetList() {
				r.lists[c.GetNamespace()] = c.GetVersion()
				d.lists[c.GetNamespace()] = c.GetVersion()
			} else {
				r.claims[c.GetNamespace()] = true
			}
		}
		d.types[t.GetStreamType()] = r
	}
	for _, w := range contract.GetRequired() {
		if w.GetContractId() != "" || w.GetUntilOperation() != 0 {
			continue
		}
		t := find(contract, w.GetStreamType())
		for _, n := range numbers(t, closing(t, w.GetCases())) {
			d.types[w.GetStreamType()].ownerless[n] = work(w)
		}
	}
	for _, c := range state.GetClosed() {
		r := d.types[c.GetStreamType()]
		if r == nil {
			// The operation adds a stream type that already has events.
			r = &typeRules{}
			d.types[c.GetStreamType()] = r
		}
		if len(c.GetNumbers()) == 0 {
			r.allClosed = true
		}
		for _, n := range c.GetNumbers() {
			r.closed[n] = true
		}
	}
	for _, ns := range state.GetClosedNamespaces() {
		d.closed[ns] = true
	}
	for _, g := range contract.GetGenerations() {
		d.generation[g.GetNamespace()] = g.GetGeneration()
	}
	return d
}

// Version is the number that the control record of every shard must have.
func (d *Definition) Version() uint64 { return d.State.GetVersion() }

// CheckVersion checks what a client knows about the contract, if anything.
func CheckVersion(epoch string, version uint64, p *v.EmissionPermit) error {
	if p.GetSourceEpoch() != "" && p.GetSourceEpoch() != epoch || p.GetVersion() != 0 && p.GetVersion() != version {
		return Changed()
	}
	return nil
}

// CheckEpoch refuses a client of another epoch, also for a saved outcome.
func CheckEpoch(epoch string, ds ...*v.CommitDecisionRequest) error {
	for _, d := range ds {
		if e := d.GetEmission().GetSourceEpoch(); e != "" && e != epoch {
			return Changed()
		}
	}
	return nil
}

// Check decides whether the decisions of one command may commit under this
// version. The caller proves in the same transaction that the version is the
// one of every shard that the command touches.
func (d *Definition) Check(epoch string, r *v.CommitAtomicRequest) error {
	ds := r.GetDecisions()
	for _, w := range ds {
		if err := d.CheckDecision(epoch, w); err != nil {
			return err
		}
	}
	for _, u := range r.GetUniques() {
		ns := u.GetNamespace()
		w := ds[u.GetStreamIndex()]
		t := d.types[w.GetStreamType()]
		if d.closed[ns] {
			return closed("the namespace of unique values")
		}
		if governed := t != nil && t.governed; governed && !t.claims[ns] || !governed && d.namespaces[ns] {
			return Refused("the emission contract has no claim rule of the stream type %q for this namespace", w.GetStreamType())
		}
	}
	for _, c := range r.GetRows() {
		if err := d.checkRow(ds[c.GetStreamIndex()].GetStreamType(), c.GetList()); err != nil {
			return err
		}
	}
	return nil
}

func (d *Definition) checkRow(typ, list string) error {
	if d.closed[list] {
		return closed("the list " + list)
	}
	t := d.types[typ]
	governed := t != nil && t.governed
	if governed {
		if _, ok := t.lists[list]; ok {
			return nil
		}
	}
	if governed || d.namespaces[list] {
		return Refused("the emission contract has no rule of the stream type %q for the list %q", typ, list)
	}
	return nil
}

// CheckDecision is Check for one stream without unique values.
func (d *Definition) CheckDecision(epoch string, r *v.CommitDecisionRequest) error {
	if err := CheckVersion(epoch, d.Version(), r.GetEmission()); err != nil {
		return err
	}
	typ := r.GetStreamType()
	t := d.types[typ]
	if t != nil && t.allClosed && len(r.GetEvents()) > 0 {
		return closed("the stream type " + typ)
	}
	if t == nil || !t.governed {
		if r.GetEmission().GetRules() != "" {
			return Refused("the emission contract does not have the stream type %q yet", typ)
		}
		return nil
	}
	if r.GetEmission().GetVersion() == 0 || r.GetEmission().GetRules() != t.rules {
		return Refused("this writer does not follow the emission contract of the stream type %q", typ)
	}
	for _, e := range r.GetEvents() {
		if name, ok := t.cases[e.GetEventNumber()]; !ok || name != e.GetEventCase() {
			return Refused("the emission contract of the stream type %q has no event case %q with the number %d", typ, e.GetEventCase(), e.GetEventNumber())
		}
		if t.closed[e.GetEventNumber()] {
			return closed("the event " + e.GetEventCase() + " of " + typ)
		}
		if w := t.ownerless[e.GetEventNumber()]; w != "" {
			return Refused("the event %q of the stream type %q requires %s, which no release handles now: hand the group over to a release that has the handler, or end its work", e.GetEventCase(), typ, w)
		}
	}
	return nil
}

// Stored returns the request with the namespaces of the active generations.
func (d *Definition) Stored(r *v.CommitAtomicRequest) *v.CommitAtomicRequest {
	if !slices.ContainsFunc(r.GetUniques(), func(u *v.UniqueChange) bool { return d.generation[u.GetNamespace()] != 0 }) &&
		!slices.ContainsFunc(r.GetRows(), func(c *v.RowChange) bool { return d.generation[c.GetList()] != 0 }) {
		return r
	}
	uniques := make([]*v.UniqueChange, len(r.GetUniques()))
	for i, u := range r.GetUniques() {
		uniques[i] = proto.CloneOf(u)
		uniques[i].SetNamespace(cellatomic.StoredNamespace(u.GetNamespace(), d.generation[u.GetNamespace()]))
	}
	rows := make([]*v.RowChange, len(r.GetRows()))
	for i, c := range r.GetRows() {
		rows[i] = proto.CloneOf(c)
		rows[i].SetList(cellatomic.StoredNamespace(c.GetList(), d.generation[c.GetList()]))
	}
	return v.CommitAtomicRequest_builder{Decisions: r.GetDecisions(), Uniques: uniques, Rows: rows}.Build()
}

// StoredList returns where the rows of a list are. While an operation rebuilds
// the list, these are the former ones, which no event can change meanwhile.
func (d *Definition) StoredList(list, version string) (string, error) {
	current, ok := d.lists[list]
	switch {
	case !ok:
		return "", Refused("the emission contract does not have the list %q", list)
	case current != version:
		return "", Refused("the list %q has the version %q in this Cell, not %q", list, current, version)
	}
	return cellatomic.StoredNamespace(list, d.generation[list]), nil
}

// LookupNamespace returns where to look up a value of the namespace.
func (d *Definition) LookupNamespace(namespace string) (string, error) {
	if d.closed[namespace] {
		return "", closed("the namespace of unique values")
	}
	return cellatomic.StoredNamespace(namespace, d.generation[namespace]), nil
}

// Permits returns what an App sends with its writes of each stream type.
func Permits(epoch string, state *v.EmissionState, declared *v.EmissionContract) map[string]*v.EmissionPermit {
	permits := map[string]*v.EmissionPermit{}
	for _, t := range declared.GetTypes() {
		permits[t.GetStreamType()] = v.EmissionPermit_builder{SourceEpoch: epoch, Version: state.GetVersion(), Rules: Rules(t)}.Build()
	}
	return permits
}

// Refusals tells for which stream types an App cannot follow the contract.
func Refusals(active, declared *v.EmissionContract) map[string]error {
	refused := map[string]error{}
	for _, t := range declared.GetTypes() {
		if err := follows(find(active, t.GetStreamType()), t); err != nil {
			refused[t.GetStreamType()] = err
		}
	}
	return refused
}

// SameEvents returns an error if an App reads the stored events of a stream
// type in another way than the contract says.
func SameEvents(active, declared *v.EmissionContract, typ string) error {
	a, mine := find(active, typ), find(declared, typ)
	if a == nil || mine == nil {
		return nil
	}
	return sameEvents(a, mine)
}

func sameEvents(active, mine *v.EmissionType) error {
	typ := mine.GetStreamType()
	if active.GetEventUnion() != mine.GetEventUnion() {
		return Refused("the stream type %q stores %s in this Cell, not %s", typ, active.GetEventUnion(), mine.GetEventUnion())
	}
	if active.GetConversion() != mine.GetConversion() {
		return Refused("the stream type %q is upcast with version %q in this Cell, not %q", typ, active.GetConversion(), mine.GetConversion())
	}
	return nil
}

// follows tells whether a release that declares mine can write under the
// contract, and otherwise how they differ.
func follows(active, mine *v.EmissionType) error {
	typ := mine.GetStreamType()
	if active == nil {
		return Refused("the stream type %q is not in the emission contract yet", typ)
	}
	if err := sameEvents(active, mine); err != nil {
		return err
	}
	if !slices.EqualFunc(active.GetClaims(), mine.GetClaims(), func(a, b *v.ClaimRule) bool { return proto.Equal(a, b) }) {
		return Refused("the stream type %q claims unique values by other rules in this Cell", typ)
	}
	if err := sameCases(active, mine); err != nil {
		return Refused("%s", message(err))
	}
	return nil
}

// sameCases compares the cases that both types have.
func sameCases(active, mine *v.EmissionType) error {
	for _, c := range mine.GetCases() {
		for _, a := range active.GetCases() {
			if (a.GetNumber() == c.GetNumber()) != (a.GetName() == c.GetName()) {
				return connect.Errorf(connect.CodeFailedPrecondition, "the stream type %q has the event case %q with the number %d, not %q with %d",
					mine.GetStreamType(), a.GetName(), a.GetNumber(), c.GetName(), c.GetNumber())
			}
			if a.GetNumber() == c.GetNumber() && active.GetConversion() == mine.GetConversion() &&
				(active.GetAnyCase() != mine.GetAnyCase() || !sameNames(reaches(active, a), reaches(mine, c), mine)) {
				return connect.Errorf(connect.CodeFailedPrecondition, "the upcaster of the stream type %q turns %q into other cases without a new version",
					mine.GetStreamType(), c.GetName())
			}
		}
	}
	return nil
}

// sameNames compares targets of a conversion. An older release does not know
// every case of the contract, which only matters for the ones it names.
func sameNames(active, mine []string, t *v.EmissionType) bool {
	if t.GetAnyCase() {
		return true
	}
	slices.Sort(active)
	slices.Sort(mine)
	return slices.Equal(active, mine)
}

func message(err error) string {
	if ce, ok := err.(*connect.Error); ok { //nolint:errorlint // Only what this package made.
		return ce.Message()
	}
	return err.Error()
}

// Missing lists the declared cases and processing that the active contract
// lacks, in a fixed order.
func Missing(active, declared *v.EmissionContract) []string {
	var out []string
	for _, t := range declared.GetTypes() {
		a := find(active, t.GetStreamType())
		if a == nil {
			continue
		}
		for _, c := range t.GetCases() {
			if !slices.ContainsFunc(a.GetCases(), func(k *v.EmissionCase) bool { return k.GetNumber() == c.GetNumber() }) {
				out = append(out, "the event case "+c.GetName()+" of "+t.GetStreamType())
			}
		}
	}
	for _, r := range declared.GetRequired() {
		if len(pending(active, r)) > 0 {
			out = append(out, "the required processing of "+work(r))
		}
	}
	slices.SortStableFunc(out, cmp.Compare[string])
	return out
}

// held returns the obligations that hold now for the same work. There can be
// one for each operation that added cases, and one for what nobody handles.
func held(c *v.EmissionContract, r *v.RequiredProcessing) []*v.RequiredProcessing {
	var out []*v.RequiredProcessing
	for _, a := range c.GetRequired() {
		if a.GetUntilOperation() == 0 && sameWork(a, r) {
			out = append(out, a)
		}
	}
	return out
}

// pending returns the cases of r that have no owner in the contract yet.
func pending(c *v.EmissionContract, r *v.RequiredProcessing) []string {
	cases := slices.Clone(r.GetCases())
	for _, a := range held(c, r) {
		if a.GetContractId() != "" {
			cases = without(cases, a.GetCases())
		}
	}
	return cases
}

func without(names, other []string) []string {
	return slices.DeleteFunc(slices.Clone(names), func(name string) bool { return slices.Contains(other, name) })
}
