package emission

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
)

const (
	// maxGroups keeps the lanes of all groups of an operation within one
	// storage transaction.
	maxGroups = 16
	// movePage bounds the entries that one call of MoveGroups reads, and
	// moveScans the places where it looks for some. After moveBytes it copies no
	// other entry, which can hold a long error.
	movePage  = 256
	moveScans = 256
	moveBytes = 1 << 20
)

const blockedReason = "EMISSION_BLOCKED"

// blocked tells that a handover cannot go on, whatever time it gets.
func blocked(format string, args ...any) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), blockedReason)
}

// IsBlocked reports whether only an abort can end the operation.
func IsBlocked(err error) bool { return cellatomic.HasReason(err, blockedReason) }

// handover is what an operation makes of the groups that it changes.
type handover []*move

type move struct {
	change *v.GroupChange
	from   *v.GroupContract
	// groups has the changed group first, and then those that split off.
	groups []group
}

type group struct {
	name, id string
	contract *v.GroupContract
}

func (m *move) name() string { return m.change.GetSubscriber() }

// next returns who does the work of a handler afterwards, or nil.
func (m *move) next(processingID, streamType string) (*group, *v.GroupHandler) {
	for i := range m.groups {
		for _, h := range m.groups[i].contract.GetHandlers() {
			if h.GetProcessingId() == processingID && h.GetStreamType() == streamType {
				return &m.groups[i], h
			}
		}
	}
	return nil, nil
}

// changes tells whether the operation gives the subscriber a contract.
func (h handover) changes(name string) bool { return h.group(name) != nil }

func (h handover) group(name string) *group {
	for _, m := range h {
		for i := range m.groups {
			if m.groups[i].name == name {
				return &m.groups[i]
			}
		}
	}
	return nil
}

// planned answers for the contracts that the operation will install.
type planned struct {
	Tx
	handover
}

func (p planned) Group(name string) (*v.GroupContract, error) {
	if g := p.group(name); g != nil {
		return g.contract, nil
	}
	return p.Tx.Group(name)
}

// checkGroups validates the changes before they meet the Cell.
func checkGroups(changes []*v.GroupChange) error {
	names, ids := map[string]bool{}, map[string]bool{}
	for _, c := range changes {
		all := append([]*v.NewGroup{v.NewGroup_builder{Subscriber: c.GetSubscriber(), Contract: c.GetContract()}.Build()}, c.GetSplit()...)
		for _, g := range all {
			if !cellatomic.ValidName(g.GetSubscriber()) || g.GetContract() == nil || names[g.GetSubscriber()] {
				return invalid("the change names %q twice or without a contract", g.GetSubscriber())
			}
			names[g.GetSubscriber()] = true
			r, err := cellstate.Registration(v.StartSubscriberRequest_builder{Subscriber: g.GetSubscriber(), Contract: g.GetContract()}.Build())
			if err != nil {
				return err
			}
			for _, id := range r.Processors {
				if ids[id] {
					return invalid("two groups have the processing ID %q", id)
				}
				ids[id] = true
			}
		}
	}
	if len(names) > maxGroups {
		return invalid("one operation changes at most %d groups", maxGroups)
	}
	return nil
}

// readMoves compares the changes with the contracts that the groups have.
func readMoves(tx Tx, changes []*v.GroupChange) (handover, error) {
	var out handover
	for _, c := range changes {
		from, err := tx.Group(c.GetSubscriber())
		if err != nil {
			return nil, err
		}
		if from == nil {
			return nil, conflict("%q has not started, so there is nothing to hand over: start it with its new contract", c.GetSubscriber())
		}
		m := &move{change: c, from: from, groups: []group{{c.GetSubscriber(), cellstate.ContractID(c.GetContract()), c.GetContract()}}}
		for _, g := range c.GetSplit() {
			m.groups = append(m.groups, group{g.GetSubscriber(), cellstate.ContractID(g.GetContract()), g.GetContract()})
		}
		if err := m.check(); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// check refuses what the new owners could not go on with.
func (m *move) check() error {
	now := m.change.GetContract()
	switch {
	case m.from.GetView() != now.GetView():
		return conflict("%q cannot change between a View and an Action", m.name())
	case m.from.GetWorkLedger() != "" && now.GetWorkLedger() != m.from.GetWorkLedger():
		return conflict("%q must keep its Action work ledger", m.name())
	case m.from.GetDurableSkips() && !now.GetDurableSkips():
		return conflict("%q must keep its durable skip ledger", m.name())
	case m.from.GetGeneration() != now.GetGeneration():
		return conflict("%q has its data in another place of the application's database, which a handover does not change", m.name())
	case len(m.change.GetSplit()) == 0:
		return nil
	case m.from.GetView() || m.from.GetShardOrder() || now.GetShardOrder():
		return conflict("only an Action without shard order can split: %q keeps the order of its events across streams", m.name())
	}
	if err := m.together(); err != nil {
		return err
	}
	for _, g := range m.change.GetSplit() {
		if m.from.GetWorkLedger() != "" && g.GetContract().GetWorkLedger() != m.from.GetWorkLedger() {
			return conflict("%q must keep the Action work ledger of %q", g.GetSubscriber(), m.name())
		}
		if m.from.GetDurableSkips() && !g.GetContract().GetDurableSkips() {
			return conflict("%q must keep the durable skip ledger of %q", g.GetSubscriber(), m.name())
		}
		if g.GetContract().GetView() || g.GetContract().GetShardOrder() {
			return conflict("%q splits off %q, which is not an Action without shard order", m.name(), g.GetSubscriber())
		}
		for _, h := range g.GetContract().GetHandlers() {
			if !cellstate.Processes(m.from, h.GetProcessingId(), h.GetStreamType()) {
				return conflict("%q takes the processing ID %q over from %q, which does not have it for the stream type %q", g.GetSubscriber(), h.GetProcessingId(), m.name(), h.GetStreamType())
			}
		}
	}
	return nil
}

// together refuses to separate handlers that change the same timers. A timer has
// the name of its owner, so the others could not change it any more.
func (m *move) together() error {
	first := map[string]*group{}
	for _, h := range m.from.GetHandlers() {
		owner := cmp.Or(h.GetTimerOwner(), h.GetProcessingId())
		g, _ := m.sameID(h.GetProcessingId())
		if g == nil {
			continue
		}
		if first[owner] == nil {
			first[owner] = g
		}
		if first[owner] != g {
			return conflict("the handlers of %q that change the timers of %q cannot go to both %q and %q", m.name(), owner, first[owner].name, g.name)
		}
	}
	return nil
}

// free checks that the names and processing IDs that come up are not in use.
func (h handover) free(tx Tx, names bool) error {
	for _, m := range h {
		for i, g := range m.groups {
			if names && i > 0 {
				if known, err := tx.Known(g.name); err != nil {
					return err
				} else if known {
					return blocked("%q exists already, so nothing can split off under this name", g.name)
				}
			}
			for _, e := range g.contract.GetHandlers() {
				id := e.GetProcessingId()
				if id == "" {
					continue
				}
				if owner, err := tx.Owner(id); err != nil {
					return err
				} else if owner != "" && owner != m.name() {
					return blocked("the processing ID %q belongs to %q and not to %q", id, owner, m.name())
				}
			}
		}
	}
	return nil
}

func handlerWork(name string, h *v.GroupHandler) *v.RequiredProcessing {
	return v.RequiredProcessing_builder{Subscriber: name, ProcessingId: h.GetProcessingId(), StreamType: h.GetStreamType()}.Build()
}

func endedWork(e *v.EndedProcessing) *v.RequiredProcessing {
	return v.RequiredProcessing_builder{Subscriber: e.GetSubscriber(), ProcessingId: e.GetProcessingId(), StreamType: e.GetStreamType()}.Build()
}

// endings are the works that the business ends by name.
type endings map[*v.EndedProcessing]bool

// has marks the work as found.
func (e endings) has(w *v.RequiredProcessing) bool {
	for named := range e {
		if sameWork(w, endedWork(named)) {
			e[named] = true
			return true
		}
	}
	return false
}

// required moves the obligations of the changed groups to their new owners and
// returns the ended ones of other groups. An obligation whose handler is gone,
// or may decline the events now, ends only by name. Otherwise it stays without
// an owner, and its events stay closed.
func (h handover) required(p *plan, active, declared *v.EmissionContract, ended []*v.EndedProcessing, number uint64) ([]*v.EndedProcessing, error) {
	var rest []*v.EndedProcessing
	named := endings{}
	for _, e := range ended {
		if h.changes(e.GetSubscriber()) {
			named[e] = false
		} else {
			rest = append(rest, e)
		}
	}
	for _, m := range h {
		if err := m.compatible(p, active); err != nil {
			return nil, err
		}
		if err := m.optional(active, named); err != nil {
			return nil, err
		}
		var next []*v.RequiredProcessing
		for _, r := range p.contract.GetRequired() {
			if r.GetSubscriber() != m.name() || r.GetUntilOperation() != 0 {
				next = append(next, r)
				continue
			}
			t := find(p.contract, r.GetStreamType())
			owner, now := m.next(r.GetProcessingId(), r.GetStreamType())
			gone := without(r.GetCases(), obliged(now))
			if kept := without(r.GetCases(), gone); len(kept) > 0 {
				n := proto.CloneOf(r)
				n.SetSubscriber(owner.name)
				n.SetContractId(owner.id)
				n.SetCases(kept)
				if r.GetContractId() == "" {
					n.SetSinceOperation(number)
					p.shut(closing(t, kept))
				}
				next = append(next, n)
			}
			if len(gone) == 0 {
				continue
			}
			p.shut(closing(t, gone))
			if r.GetContractId() != "" {
				p.wait(m.name())
			}
			n := proto.CloneOf(r)
			n.SetCases(gone)
			if named.has(r) {
				n.SetUntilOperation(number)
			} else {
				n.SetContractId("")
			}
			next = append(next, n)
		}
		p.contract.SetRequired(next)
	}
	for e, found := range named {
		if !found {
			return nil, conflict("%s has no work for the stream type %q to end, or its new contract still has it", work(endedWork(e)), e.GetStreamType())
		}
	}
	for _, r := range declared.GetRequired() {
		g := h.group(r.GetSubscriber())
		if g == nil {
			continue
		}
		if g.id != r.GetContractId() {
			return nil, conflict("%s is required under another contract than the one that the change gives it", work(r))
		}
		// Work that nobody handled until now has its owner back above, so what is
		// left is new.
		if cases := pending(p.contract, r); len(cases) > 0 {
			n := proto.CloneOf(r)
			n.SetCases(cases)
			n.SetSinceOperation(number)
			p.shut(closing(find(p.contract, r.GetStreamType()), cases))
			p.contract.SetRequired(append(p.contract.GetRequired(), n))
		}
	}
	return rest, nil
}

// obliged returns the cases that a handler may not decline.
func obliged(h *v.GroupHandler) []string {
	if h.GetOptionalProcessing() {
		return nil
	}
	return h.GetCases()
}

// optional refuses to drop cases that nobody requires without being told to.
func (m *move) optional(active *v.EmissionContract, named endings) error {
	for _, old := range m.from.GetHandlers() {
		w := handlerWork(m.name(), old)
		_, now := m.next(old.GetProcessingId(), old.GetStreamType())
		gone := without(old.GetCases(), now.GetCases())
		for _, r := range held(active, w) {
			gone = without(gone, r.GetCases())
		}
		if len(gone) > 0 && !named.has(w) {
			return conflict("%s handles %s of the stream type %q, which the new contract leaves out: end this work by name (WithEndedProcessing), or keep the handler", work(w), strings.Join(gone, ", "), old.GetStreamType())
		}
	}
	return nil
}

// compatible tells whether the new handlers can take the unread events. Only
// the operation itself can change how stored events are converted: it waits
// until the former owner has handled all of them.
func (m *move) compatible(p *plan, active *v.EmissionContract) error {
	for _, old := range m.from.GetHandlers() {
		_, now := m.next(old.GetProcessingId(), old.GetStreamType())
		if err := m.fixed(p, old, now); err != nil {
			return err
		}
		if now == nil {
			if _, other := m.sameID(old.GetProcessingId()); other != nil {
				return conflict("the processing ID %q of %q moves from the stream type %q to %q: use another ID", old.GetProcessingId(), m.name(), old.GetStreamType(), other.GetStreamType())
			}
			continue
		}
		if old.GetEventUnion() != now.GetEventUnion() {
			return conflict("%q reads the stream type %q as %s, and the new contract as %s", m.name(), old.GetStreamType(), old.GetEventUnion(), now.GetEventUnion())
		}
		if old.GetConversion() == now.GetConversion() {
			continue
		}
		before, after := find(active, old.GetStreamType()), find(p.contract, old.GetStreamType())
		if before.GetConversion() != old.GetConversion() || after.GetConversion() != now.GetConversion() || before == nil {
			return conflict("%q reads the stream type %q with the upcaster version %q, and the new contract with %q, which the emission contract does not change here", m.name(), old.GetStreamType(), old.GetConversion(), now.GetConversion())
		}
		p.wait(m.name())
	}
	return nil
}

// fixed keeps what only the destinations of fixed sends know in reach. The new
// handler asks the same ones about every event that was delivered. An event that
// it does not take has to pass its former owner first.
func (m *move) fixed(p *plan, old, now *v.GroupHandler) error {
	if len(old.GetFixedSends()) == 0 {
		return nil
	}
	if now != nil && !cellstate.SameFixedSends(old, now) {
		return conflict("the processing ID %q of %q changes the destinations of its fixed sends, which can still be on their way: use another ID", old.GetProcessingId(), m.name())
	}
	if gone := without(old.GetCases(), now.GetCases()); len(gone) > 0 {
		// Without new ones, its former owner has then passed all of them.
		left := proto.CloneOf(old)
		left.SetCases(gone)
		p.shutHandler(p.contract, left)
		p.wait(m.name())
	}
	return nil
}

func (m *move) sameID(id string) (*group, *v.GroupHandler) {
	if id != "" {
		for i := range m.groups {
			for _, h := range m.groups[i].contract.GetHandlers() {
				if h.GetProcessingId() == id {
					return &m.groups[i], h
				}
			}
		}
	}
	return nil, nil
}

// FreezeGroups stops the groups in two steps, because a worker can finish what
// it has. The first one allows no new grant or renewal. The second one waits
// for the grants to end and takes them from their workers.
func (s *Service) FreezeGroups(ctx context.Context, r *v.FreezeGroupsRequest) (*v.FreezeGroupsResponse, error) {
	op, err := s.stage(ctx, r.GetStage(), func(tx Tx, state *v.EmissionState, op *v.EmissionOperation) error {
		if len(op.GetGroups()) == 0 {
			return conflict("the operation %q hands over no group", op.GetId())
		}
		switch op.GetStage() {
		case v.EmissionOperation_STAGE_CLOSED:
			if err := settled(tx, state, op); err != nil {
				return err
			}
			if err := setLanes(tx, op, true); err != nil {
				return err
			}
			op.SetStage(v.EmissionOperation_STAGE_FREEZING)
		case v.EmissionOperation_STAGE_FREEZING:
			for _, g := range op.GetGroups() {
				name := g.GetChange().GetSubscriber()
				if ended, err := tx.Fence(name); err != nil {
					return err
				} else if !ended {
					return waiting("a worker of %q still has a grant, which the change %q does not renew", name, op.GetId())
				}
			}
			// The last acknowledgements came after the first step.
			if err := settled(tx, state, op); IsDraining(err) {
				op.SetStage(v.EmissionOperation_STAGE_CLOSED)
				if err := setLanes(tx, op, false); err != nil {
					return err
				}
				break
			} else if err != nil {
				return err
			}
			if err := fork(tx, op); err != nil {
				return err
			}
			op.SetStage(v.EmissionOperation_STAGE_FROZEN)
			op.SetMoved(!slices.ContainsFunc(op.GetGroups(), func(g *v.GroupMove) bool { return len(g.GetChange().GetSplit()) > 0 }))
		case v.EmissionOperation_STAGE_FROZEN:
			return nil // The answer got lost.
		case v.EmissionOperation_STAGE_UNSPECIFIED, v.EmissionOperation_STAGE_CLOSING,
			v.EmissionOperation_STAGE_ACTIVATED, v.EmissionOperation_STAGE_ABORTED:
			return conflict("the operation %q cannot freeze its groups now", op.GetId())
		}
		return save(tx, operationKey+op.GetId(), op)
	})
	if err != nil {
		return nil, err
	}
	return v.FreezeGroupsResponse_builder{Operation: op}.Build(), nil
}

// waiting asks the client to call again.
func waiting(format string, args ...any) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), drainingReason)
}

// setLanes stops or releases the changed groups under their former contract.
func setLanes(tx Tx, op *v.EmissionOperation, frozen bool) error {
	for _, g := range op.GetGroups() {
		if err := tx.SetLanes(g.GetChange().GetSubscriber(), g.GetFromContractId(), frozen); err != nil {
			return err
		}
	}
	return nil
}

// settled checks what the former owners have to finish themselves.
func settled(tx Tx, state *v.EmissionState, op *v.EmissionOperation) error {
	active, err := readContract(tx.Get, state.GetContractId())
	if err != nil {
		return err
	}
	if err := drained(tx, op, active); err != nil {
		return err
	}
	for _, g := range op.GetGroups() {
		name := g.GetChange().GetSubscriber()
		from, err := tx.Group(name)
		if err != nil {
			return err
		}
		if cellstate.ContractID(from) != g.GetFromContractId() {
			return conflict("%q has another contract than the operation %q hands over: abort it", name, op.GetId())
		}
		if open, err := tx.Unresolved(name); err != nil {
			return err
		} else if open {
			return waiting("%q has sent a request without a known outcome: only the release that sent it can finish the event", name)
		}
		if from.GetAllowOmission() {
			if pending, err := omitting(tx, name, len(op.GetCut())); err != nil {
				return err
			} else if pending {
				return waiting("an operator omits an event of %q, which only the contract that it began under can finish", name)
			}
		}
		if from.GetShardOrder() || !g.GetChange().GetContract().GetShardOrder() {
			continue
		}
		for j := range op.GetCut() {
			parked, err := tx.State(j, cellstate.ParkedRoot(name), "", 1)
			if err != nil {
				return err
			}
			if len(parked) > 0 {
				return waiting("%q has a parked stream on shard %d, and its new contract keeps the order of the shard", name, j)
			}
		}
	}
	return nil
}

// omitting tells whether a View has an omission without a result.
func omitting(tx Tx, name string, shards int) (bool, error) {
	for j := range shards {
		for after := ""; ; {
			entries, err := tx.State(j, cellstate.Failing(name), after, movePage)
			if err != nil {
				return false, err
			}
			for _, e := range entries {
				if reserved, err := cellstate.ReservedEntry(e, name); err != nil || reserved {
					return reserved, err
				}
				after = e.GetKey()
			}
			if len(entries) < movePage {
				break
			}
		}
	}
	return false, nil
}

// fork starts the groups that split off, where the frozen ones are.
func fork(tx Tx, op *v.EmissionOperation) error {
	moves, err := operationMoves(tx, op)
	if err != nil {
		return err
	}
	if err := moves.free(tx, true); err != nil {
		return err
	}
	for _, m := range moves {
		for _, g := range m.groups[1:] {
			if err := tx.Fork(m.name(), g.name, g.id); err != nil {
				return err
			}
			if err := putContract(tx, g); err != nil {
				return err
			}
		}
	}
	return nil
}

func operationMoves(tx Tx, op *v.EmissionOperation) (handover, error) {
	changes := make([]*v.GroupChange, len(op.GetGroups()))
	for i, g := range op.GetGroups() {
		changes[i] = g.GetChange()
	}
	return readMoves(tx, changes)
}

func putContract(tx Tx, g group) error {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(g.contract)
	if err != nil {
		return err
	}
	return tx.Change(0, v.StateChange_builder{Key: cellstate.ContractKey(g.name), Value: data, IfVersion: cellstate.Any}.Build())
}

// MoveGroups copies one page of what the frozen groups have not finished. The
// operation remembers where it is, so a page takes effect once.
func (s *Service) MoveGroups(ctx context.Context, r *v.MoveGroupsRequest) (*v.MoveGroupsResponse, error) {
	op, err := s.stage(ctx, r.GetStage(), func(tx Tx, _ *v.EmissionState, op *v.EmissionOperation) error {
		if op.GetStage() != v.EmissionOperation_STAGE_FROZEN {
			return conflict("the operation %q has not frozen its groups", op.GetId())
		}
		if op.GetMoved() || op.GetMoveCursor() != r.GetCursor() {
			return nil // Another process went on, or the answer got lost.
		}
		moves, err := operationMoves(tx, op)
		if err != nil {
			return err
		}
		places := moves.places(len(op.GetCut()))
		n, after, err := parseCursor(op.GetMoveCursor(), len(places))
		if err != nil {
			return err
		}
		size := 0
		for left, scans := movePage, 0; n < len(places) && left > 0 && size < moveBytes && scans < moveScans; scans++ {
			at := places[n]
			entries, err := tx.State(at.shard, cellstate.Failing(at.from), after, left)
			if err != nil {
				return err
			}
			whole := len(entries) < left
			for i, e := range entries {
				if err := at.copy(tx, e); err != nil {
					return err
				}
				after = e.GetKey()
				if size += len(e.GetValue()); size >= moveBytes {
					whole = whole && i == len(entries)-1
					break
				}
			}
			if whole {
				n, after = n+1, ""
			}
			left -= len(entries)
		}
		op.SetMoved(n == len(places))
		op.SetMoveCursor(strconv.Itoa(n) + "/" + after)
		return save(tx, operationKey+op.GetId(), op)
	})
	if err != nil {
		return nil, err
	}
	return v.MoveGroupsResponse_builder{Operation: op}.Build(), nil
}

func parseCursor(cursor string, places int) (n int, after string, err error) {
	if cursor == "" {
		return 0, "", nil
	}
	index, after, ok := strings.Cut(cursor, "/")
	n, err = strconv.Atoi(index)
	if !ok || err != nil || n < 0 || n >= places {
		return 0, "", connect.NewError(connect.CodeDataLoss, "the cursor of the handover is damaged")
	}
	return n, after, nil
}

// place is where a frozen group keeps what a split copies to another group.
type place struct {
	shard    int
	from, to string
}

// places lists them in an order that depends only on the operation.
func (h handover) places(shards int) []place {
	var out []place
	for _, m := range h {
		for j := range shards {
			for _, g := range m.groups[1:] {
				out = append(out, place{j, m.name(), g.name})
			}
		}
	}
	return out
}

func (p place) copy(tx Tx, e *v.StateEntry) error {
	change, err := cellstate.CopyEntry(e, p.from, p.to)
	if err != nil || change == nil {
		return err
	}
	return tx.Change(p.shard, change)
}

// install gives the groups to their new owners.
func (h handover) install(tx Tx, next *v.EmissionContract) error {
	for _, m := range h {
		for i, g := range m.groups {
			if err := tx.SetLanes(g.name, g.id, false); err != nil {
				return err
			}
			if i == 0 {
				if err := putContract(tx, g); err != nil {
					return err
				}
			}
			for _, e := range g.contract.GetHandlers() {
				if e.GetProcessingId() != "" {
					if err := tx.SetOwner(e.GetProcessingId(), g.name); err != nil {
						return err
					}
				}
			}
		}
		for _, old := range m.from.GetHandlers() {
			id := old.GetProcessingId()
			if _, now := m.sameID(id); id == "" || now != nil {
				continue
			}
			// Only the group may take up work that is still required.
			if len(held(next, handlerWork(m.name(), old))) > 0 {
				continue
			}
			if err := tx.SetOwner(id, ""); err != nil {
				return err
			}
		}
	}
	return h.moveWaits(tx)
}

// giveUp frees the processing IDs of work that a group without the handler kept
// until this operation ended it. No other group could take them before.
func giveUp(tx Tx, h handover, active, next *v.EmissionContract, number uint64) error {
	for _, r := range next.GetRequired() {
		ownerless := slices.ContainsFunc(held(active, r), func(a *v.RequiredProcessing) bool { return a.GetContractId() == "" })
		if r.GetUntilOperation() != number || r.GetProcessingId() == "" || h.changes(r.GetSubscriber()) || !ownerless {
			continue
		}
		g, err := tx.Group(r.GetSubscriber())
		if err != nil {
			return err
		}
		if slices.ContainsFunc(g.GetHandlers(), func(e *v.GroupHandler) bool { return e.GetProcessingId() == r.GetProcessingId() }) {
			continue // It still has the handler for other events.
		}
		if err := tx.SetOwner(r.GetProcessingId(), ""); err != nil {
			return err
		}
	}
	return nil
}

// undo releases the groups under their former contracts.
func undo(tx Tx, op *v.EmissionOperation) error {
	if op.GetStage() != v.EmissionOperation_STAGE_FREEZING && op.GetStage() != v.EmissionOperation_STAGE_FROZEN {
		return nil
	}
	if op.GetStage() == v.EmissionOperation_STAGE_FROZEN {
		for _, g := range op.GetGroups() {
			for _, n := range g.GetChange().GetSplit() {
				if err := tx.Drop(n.GetSubscriber()); err != nil {
					return err
				}
			}
		}
	}
	return setLanes(tx, op, false)
}
