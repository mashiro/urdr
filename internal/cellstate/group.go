package cellstate

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// Contract identifies a fixed group and the processing IDs it exclusively owns.
// An empty ID identifies a subscriber using the mutable handler version protocol.
type Contract struct {
	ID         string
	Processors []string
	name       string
	group      *v.GroupContract
}

const maxHandlers = 256

// Registration validates a group's first registration and every restart.
// Worker count, retry delays and the initial start choice do not change identity.
func Registration(r *v.StartSubscriberRequest) (Contract, error) {
	g, name := r.GetContract(), r.GetSubscriber()
	c := Contract{name: name, group: g}
	if g == nil {
		return c, nil
	}
	invalid := func(format string, args ...any) (Contract, error) {
		return Contract{}, connect.Errorf(connect.CodeInvalidArgument, "%s %q: %s", kind(g), name, fmt.Sprintf(format, args...))
	}
	n := len(g.GetHandlers())
	switch {
	case r.HasFromSubscriber() || r.GetHandlerVersion() != 0:
		return invalid("a fixed group cannot copy progress or change its handler version")
	case g.GetWorkLedger() != "" && (g.GetView() || !cellatomic.ValidName(g.GetWorkLedger())):
		return invalid("invalid Action work ledger")
	case g.GetSkipLedger() != "" && (g.GetView() && g.GetGeneration() == "" || !cellatomic.ValidName(g.GetSkipLedger())):
		return invalid("only an Action or a tracked View has a skip ledger, with a valid identity")
	case g.GetGiveUpAfterNanos() < 0 || g.GetGiveUpAfterNanos() > 0 && g.GetView():
		return invalid("only an Action can give up after a positive duration")
	case n == 0:
		return invalid("register a handler before starting it")
	case n > maxHandlers:
		return invalid("%d handlers exceed the limit of %d", n, maxHandlers)
	case g.GetGeneration() != "" && (!g.GetView() || !cellatomic.ValidName(g.GetGeneration())):
		return invalid("only a View has a generation, with a valid name")
	case g.GetGeneration() != "" && !tracked(name):
		return invalid("the subscriber of a tracked View is named view@generation")
	case g.GetBatch() && (!g.GetView() || n != 1 && g.GetGeneration() == ""):
		return invalid("a batch observer needs a View of its own")
	}
	seen := map[string]bool{}
	for i, h := range g.GetHandlers() {
		if !cellatomic.ValidName(h.GetStreamType()) || !cellatomic.ValidName(h.GetEventUnion()) || len(h.GetCases()) == 0 {
			return invalid("handler %d names no valid stream type and event cases", i+1)
		}
		if slices.ContainsFunc(h.GetCases(), func(name string) bool { return !cellatomic.ValidName(name) }) {
			return invalid("handler %d names an invalid event case", i+1)
		}
		if c := h.GetConversion(); c != "" && !cellatomic.ValidName(c) {
			return invalid("handler %d names an invalid conversion", i+1)
		}
		if err := checkWaits(g, h); err != "" {
			return invalid("handler %d %s", i+1, err)
		}
		if err := checkFixed(g, h); err != "" {
			return invalid("handler %d %s", i+1, err)
		}
		id := h.GetProcessingId()
		if g.GetView() {
			if h.GetOptionalProcessing() {
				return invalid("only Action handlers can be optional")
			}
			if id != "" || seen[h.GetStreamType()] {
				return invalid("handler %d has a processing ID or repeats a stream type", i+1)
			}
			seen[h.GetStreamType()] = true
		} else {
			if !cellatomic.ValidName(id) || seen[id] {
				return invalid("handler %d has an invalid or repeated processing ID", i+1)
			}
			seen[id] = true
			c.Processors = append(c.Processors, id)
		}
	}
	for i, h := range g.GetHandlers() {
		if owner := h.GetTimerOwner(); owner != "" && !slices.Contains(c.Processors, owner) {
			return invalid("handler %d uses the timers of %q, which is no processing ID of the group", i+1, owner)
		}
	}
	// A server must not register what it cannot compare.
	if newer(g) {
		return Contract{}, incompatible("%s %q uses a contract that this Cell server does not know: upgrade the server", kind(g), name)
	}
	slices.Sort(c.Processors)
	c.ID = ContractID(g)
	return c, nil
}

func tracked(subscriber string) bool {
	_, _, ok := TrackedView(subscriber)
	return ok
}

// checkWaits returns what is wrong with the Views that a handler waits for.
func checkWaits(g *v.GroupContract, h *v.GroupHandler) string {
	last := ""
	for _, w := range h.GetWaits() {
		switch {
		case g.GetView():
			return "waits for a View, which only an Action can"
		case !cellatomic.ValidName(w.GetView()) || strings.ContainsAny(w.GetView(), "#@"):
			return "waits for a View with an invalid name"
		case w.GetView() <= last:
			return "repeats a View it waits for, or does not sort them"
		}
		last = w.GetView()
	}
	return ""
}

// TrackedView splits the subscriber of a generation of a tracked View into the
// name of the View and that of the generation. A contract with a generation has
// a subscriber of this form.
func TrackedView(subscriber string) (view, generation string, ok bool) {
	view, generation, ok = strings.Cut(subscriber, "@")
	return view, generation, ok && view != "" && generation != "" && !strings.Contains(generation, "@")
}

// newer reports a contract with fields that this release does not know.
func newer(g *v.GroupContract) bool {
	return len(g.ProtoReflect().GetUnknown()) > 0 || slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool {
		return len(h.ProtoReflect().GetUnknown()) > 0 || slices.ContainsFunc(h.GetWaits(), func(w *v.ViewWait) bool {
			return len(w.ProtoReflect().GetUnknown()) > 0
		}) || slices.ContainsFunc(h.GetFixedSends(), func(d *v.FixedDestination) bool {
			return len(d.ProtoReflect().GetUnknown()) > 0
		})
	})
}

// ContractID identifies the content of a contract. It is empty without one.
// Releases compare it, so the encoding must stay the same: a new field may only
// add to it when the field is set.
func ContractID(g *v.GroupContract) string {
	if g == nil {
		return ""
	}
	var b []byte
	num := func(n int) { b = binary.AppendUvarint(b, uint64(n)) }
	text := func(s string) {
		num(len(s))
		b = append(b, s...)
	}
	flag := func(set bool) {
		if set {
			num(1)
		} else {
			num(0)
		}
	}
	flag(g.GetView())
	flag(g.GetShardOrder())
	flag(g.GetBatch())
	b = binary.AppendUvarint(b, g.GetRevision())
	num(len(g.GetHandlers()))
	for _, h := range g.GetHandlers() {
		text(h.GetStreamType())
		text(h.GetEventUnion())
		text(h.GetProcessingId())
		num(len(h.GetCases()))
		for _, c := range h.GetCases() {
			text(c)
		}
	}
	// What follows is there only when it is set. Each part begins with a number
	// that no other one has, so that two contracts never give the same bytes.
	if g.GetGeneration() != "" {
		num(0)
		text(g.GetGeneration())
	}
	for i, h := range g.GetHandlers() {
		if h.GetConversion() != "" {
			num(i + 1)
			text(h.GetConversion())
		}
	}
	for i, h := range g.GetHandlers() {
		if h.GetOptionalProcessing() {
			num(maxHandlers + 2)
			num(i)
		}
	}
	if g.GetGiveUpAfterNanos() != 0 {
		num(maxHandlers + 3)
		b = binary.AppendVarint(b, g.GetGiveUpAfterNanos())
	}
	for i, h := range g.GetHandlers() {
		if h.GetTimerOwner() != "" {
			num(maxHandlers + 4)
			num(i)
			text(h.GetTimerOwner())
		}
	}
	for i, h := range g.GetHandlers() {
		if len(h.GetWaits()) > 0 {
			num(maxHandlers + 5)
			num(i)
			num(len(h.GetWaits()))
			for _, w := range h.GetWaits() {
				text(w.GetView())
				flag(w.GetPublic())
			}
		}
	}
	if g.GetSkipLedger() != "" {
		num(maxHandlers + 6)
		text(g.GetSkipLedger())
	}
	if g.GetWorkLedger() != "" {
		num(maxHandlers + 7)
		text(g.GetWorkLedger())
	}
	for i, h := range g.GetHandlers() {
		if len(h.GetFixedSends()) > 0 {
			num(maxHandlers + 80)
			num(i)
			num(len(h.GetFixedSends()))
			for _, d := range h.GetFixedSends() {
				for _, s := range []string{d.GetName(), d.GetProcedure(), d.GetSource(), d.GetEpoch(), d.GetOperation(), d.GetTargetRules()} {
					text(s)
				}
			}
		}
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// ContractKey is the key on shard zero that holds the contract a fixed group
// was registered with. It never changes. A subscriber without one is not a
// fixed group, whatever its lanes say.
func ContractKey(name string) string { return ContractPrefix + Component(name) }

// ContractPrefix groups the contracts of all fixed groups.
const ContractPrefix = "contract/"

func readContract(name string, stored *v.StateEntry) (*v.GroupContract, error) {
	if stored.GetVersion() == 0 {
		return nil, nil
	}
	g := new(v.GroupContract)
	if err := proto.Unmarshal(stored.GetValue(), g); err != nil || len(g.GetHandlers()) == 0 {
		return nil, ContractDamaged(name)
	}
	if newer(g) {
		return nil, incompatible("a newer urdr version registered the contract of subscriber %q", name)
	}
	return g, nil
}

// Contracts returns the registered contracts of subscribers. One that has none,
// or whose contract this version cannot read, has nil.
func Contracts(ctx context.Context, c Storage, names []string) ([]*v.GroupContract, error) {
	out := make([]*v.GroupContract, len(names))
	if len(names) == 0 {
		return out, nil
	}
	keys := make([]string, len(names))
	for i, name := range names {
		keys[i] = ContractKey(name)
	}
	res, err := c.GetState(ctx, v.GetStateRequest_builder{Keys: keys}.Build())
	if err != nil {
		return nil, err
	}
	if len(res.GetEntries()) != len(names) {
		return nil, connect.NewError(connect.CodeDataLoss, "missing state result")
	}
	for i, e := range res.GetEntries() {
		// Registration and delivery report a contract that is damaged or newer.
		out[i], _ = readContract(names[i], e)
	}
	return out, nil
}

// HandedOver tells whether the entry of ContractKey holds another contract than
// the one of a worker that the Cell does not know any more. An operation has
// installed it then, and otherwise an operator has cleared the lane.
func HandedOver(name, contractID string, stored *v.StateEntry) (bool, error) {
	g, err := readContract(name, stored)
	if Incompatible(err) {
		return true, nil // A newer release has it.
	}
	return g != nil && ContractID(g) != contractID, err
}

// Owner is what one lane of a subscriber says about its registration, or the
// record of its first start.
type Owner struct {
	ContractID string
	Started    bool
	// Damaged tells that the lane may have lost its contract.
	Damaged bool
	// Frozen tells that the group changes hands.
	Frozen bool
	// Start tells that this is the record of the first start and not a lane.
	Start bool
}

// Started tells whether a subscriber has a position.
func Started(owners []Owner) bool {
	return slices.ContainsFunc(owners, func(o Owner) bool { return o.Started })
}

// registered reads the contract that a subscriber was registered with, or nil
// if it has none. One transaction stores the contract and every lane, so a lane
// that names another one shows that something was lost. No guess about which of
// them is right may move the subscriber's position.
func registered(name string, stored *v.StateEntry, owners []Owner) (*v.GroupContract, error) {
	g, err := readContract(name, stored)
	if err != nil {
		return nil, err
	}
	return g, checkOwners(name, g, owners)
}

// checkOwners tells which records do not fit together. It blames one only if
// nothing else can be wrong. g is nil if no contract is stored.
func checkOwners(name string, g *v.GroupContract, owners []Owner) error {
	id := ContractID(g)
	var lane, start, agrees bool
	for _, o := range owners {
		differs := o.ContractID != id
		if g != nil {
			differs = differs && o.Started && !o.Damaged
		}
		start = start || differs && o.Start
		lane = lane || differs && !o.Start
		agrees = agrees || !differs && o.Started && !o.Damaged && !o.Start
	}
	switch {
	case !lane && !start:
		return nil
	case !lane && agrees:
		return StartDamaged(name)
	case g == nil && !agrees:
		return connect.Errorf(connect.CodeDataLoss, "the contract of subscriber %q is missing: restore it or use a new name", name)
	case !lane:
		return connect.Errorf(connect.CodeDataLoss, "the contract and the start record of subscriber %q do not belong together: restore them or use a new name", name)
	}
	return connect.Errorf(connect.CodeDataLoss, "the contract of subscriber %q does not belong to every lane: either can be damaged, so compare the lanes with each other before you restore one, or use a new name", name)
}

// CheckOwners reports a contract that is damaged, lost or not the one of the
// owners.
func CheckOwners(name string, stored *v.StateEntry, owners []Owner) error {
	_, err := registered(name, stored, owners)
	return err
}

// StartDamaged reports a record of the first start that does not fit healthy
// lanes, or that nobody can read.
func StartDamaged(name string) error {
	return connect.Errorf(connect.CodeDataLoss, "the start record of subscriber %q is damaged: restore it, or clear it if every lane of the subscriber is healthy", name)
}

// ContractDamaged reports a contract that nobody can read.
func ContractDamaged(name string) error {
	return connect.Errorf(connect.CodeDataLoss, "the contract of subscriber %q is damaged", name)
}

// Group returns the contract of a View or an Action for a change that depends
// on its work. It checks the contract like a registration does. The result is
// nil until every lane is placed, which the next registration does.
func Group(name string, stored *v.StateEntry, owners []Owner, placed bool) (*v.GroupContract, error) {
	g, err := registered(name, stored, owners)
	if err != nil {
		return nil, err
	}
	if g == nil && Started(owners) {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q is a Reactor and not a View or an Action", name)
	}
	if !placed {
		return nil, nil
	}
	return g, nil
}

// CheckUnfixed refuses an administrative change that only a Reactor allows.
func CheckUnfixed(name string, stored *v.StateEntry, owners []Owner) error {
	if stored.GetVersion() != 0 {
		return ProtectedGroup()
	}
	return checkOwners(name, nil, owners)
}

// Register compares the registration with the entry of ContractKey and the
// lanes. The caller commits the changes on shard zero with the first position.
func (c Contract) Register(stored *v.StateEntry, owners []Owner) ([]*v.StateChange, error) {
	old, err := registered(c.name, stored, owners)
	if err != nil {
		return nil, err
	}
	if old == nil && !Started(owners) && c.group != nil {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(c.group)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid group contract").WithCause(err)
		}
		return []*v.StateChange{v.StateChange_builder{Key: ContractKey(c.name), Value: data}.Build()}, nil
	}
	if ContractID(old) == c.ID {
		return nil, nil
	}
	return nil, incompatible("subscriber %q has a different contract: %s", c.name, strings.Join(differences(old, c.group), "; "))
}

// CheckSource refuses to copy the position of a subscriber that is not the
// one the App registers under that name. The stored entry is that of its
// ContractKey, and the owners are its lanes. One that has neither can still
// become the right one.
func CheckSource(r *v.StartSubscriberRequest, stored *v.StateEntry, owners []Owner) error {
	from := r.GetFromSubscriber()
	g, err := registered(from, stored, owners)
	if err != nil {
		return err
	}
	if g == nil && !Started(owners) {
		return nil
	}
	if r.HasFromContractId() && r.GetFromContractId() != ContractID(g) {
		return incompatible("subscriber %q cannot start from %q, which has a different contract in the Cell", r.GetSubscriber(), from)
	}
	return nil
}

func kind(g *v.GroupContract) string {
	switch {
	case g == nil:
		return "Reactor"
	case g.GetView():
		return "View"
	}
	return "Action"
}

// differences names what an operator has to restore. Contracts hold only names
// from the application's code, so they can go into a log.
func differences(old, now *v.GroupContract) []string {
	if kind(old) != kind(now) {
		return []string{fmt.Sprintf("registered as %s, now %s", kind(old), kind(now))}
	}
	var out []string
	diff := func(what string, a, b any) {
		if x, y := fmt.Sprint(a), fmt.Sprint(b); x != y {
			out = append(out, fmt.Sprintf("%s registered as %s, now %s", what, brief(x), brief(y)))
		}
	}
	order := func(g *v.GroupContract) string {
		if g.GetShardOrder() {
			return "by shard"
		}
		return "by stream"
	}
	diff("revision", old.GetRevision(), now.GetRevision())
	diff("order", order(old), order(now))
	diff("batch", old.GetBatch(), now.GetBatch())
	diff("give up after (ns)", old.GetGiveUpAfterNanos(), now.GetGiveUpAfterNanos())
	diff("Action work ledger", old.GetWorkLedger(), now.GetWorkLedger())
	diff("skip ledger", old.GetSkipLedger(), now.GetSkipLedger())
	diff("place in the application's database", old.GetGeneration(), now.GetGeneration())
	diff("handler count", len(old.GetHandlers()), len(now.GetHandlers()))
	for i := range min(len(old.GetHandlers()), len(now.GetHandlers())) {
		a, b := old.GetHandlers()[i], now.GetHandlers()[i]
		what := fmt.Sprintf("handler %d ", i+1)
		diff(what+"stream type", a.GetStreamType(), b.GetStreamType())
		diff(what+"event union", a.GetEventUnion(), b.GetEventUnion())
		diff(what+"processing ID", a.GetProcessingId(), b.GetProcessingId())
		diff(what+"conversion", a.GetConversion(), b.GetConversion())
		diff(what+"owner of the timers", a.GetTimerOwner(), b.GetTimerOwner())
		diff(what+"optional processing", a.GetOptionalProcessing(), b.GetOptionalProcessing())
		diff(what+"Views to wait for", waits(a), waits(b))
		diff(what+"fixed sends", fixedDestinations(a), fixedDestinations(b))
		// A union can have many cases. Name only those that differ.
		if gone, added := without(a.GetCases(), b.GetCases()), without(b.GetCases(), a.GetCases()); len(gone)+len(added) > 0 {
			out = append(out, fmt.Sprintf("%scases removed %s, added %s", what, brief(fmt.Sprint(gone)), brief(fmt.Sprint(added))))
		} else {
			diff(what+"case order", a.GetCases(), b.GetCases())
		}
	}
	const most = 4
	if len(out) > most {
		out = append(out[:most], fmt.Sprintf("and %d more", len(out)-most))
	}
	return out
}

func waits(h *v.GroupHandler) []string {
	var out []string
	for _, w := range h.GetWaits() {
		if w.GetPublic() {
			out = append(out, w.GetView()+" in public")
		} else {
			out = append(out, w.GetView())
		}
	}
	return out
}

func without(names, other []string) []string {
	return slices.DeleteFunc(slices.Clone(names), func(name string) bool { return slices.Contains(other, name) })
}

func brief(s string) string {
	const most = 200
	if len(s) > most {
		s = strings.ToValidUTF8(s[:most], "") + "…"
	}
	return fmt.Sprintf("%q", s)
}

const incompatibleReason = "INCOMPATIBLE_CONTRACT"

func incompatible(format string, args ...any) *connect.Error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), incompatibleReason)
}

// Refused returns an error that Incompatible reports, for a registration that
// the application's database does not accept.
func Refused(format string, args ...any) *connect.Error { return incompatible(format, args...) }

// Incompatible reports whether err refuses a registration that will not succeed
// later either, because a contract never changes. Other failures, such as a
// source that has not started, can pass.
func Incompatible(err error) bool { return cellatomic.HasReason(err, incompatibleReason) }

// Registered checks the server's answer to a registration.
func (c Contract) Registered(id string) error {
	switch id {
	case c.ID:
		return nil
	case "":
		return incompatible("the Cell server does not support Views and Actions: upgrade it before starting %q", c.name)
	}
	return incompatible("the Cell server identifies the contract of %q differently: run the same urdr version on both", c.name)
}

// AlreadyOwned rejects moving an Action by registering it under a new name.
func AlreadyOwned(id, name, owner string) error {
	return incompatible("subscriber %q cannot use processing ID %q, which belongs to %q", name, id, owner)
}

// ProtectedGroup rejects administrative changes that bypass the contract.
func ProtectedGroup() error {
	return connect.NewError(connect.CodeFailedPrecondition, "the registered group does not allow this operation")
}
