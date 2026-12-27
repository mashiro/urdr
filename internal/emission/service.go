package emission

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// FirstVersion is the version of the empty contract of a new Cell.
const FirstVersion = 1

// Get returns a record of this package, or nil.
type Get func(key string) ([]byte, error)

// Tx is one storage transaction. Its reads and writes take effect together or
// not at all, and it fails or runs again when what it read has changed.
type Tx interface {
	Get(key string) ([]byte, error)
	Put(key string, value []byte) error
	// Stop waits for the writers that have read a control record and keeps
	// others from reading one until the transaction ends. Storage that detects
	// the conflict at the commit needs to do nothing.
	Stop() error
	// SetVersion writes the version to the control record of every shard. It is
	// DataLoss when a record does not have the version before it.
	SetVersion(version uint64) error
	Written(streamType string) (bool, error)
	// Ends returns the position of the last event of every shard at once.
	Ends() ([]string, error)
	// Group returns the contract of a fixed group that has a position on every
	// shard, or nil. It fails like cellstate.Group.
	Group(name string) (*v.GroupContract, error)
	// Handled tells whether a subscriber is done with everything through ends.
	// It is not while a shard with an end has a parked stream, whatever the
	// position of the event.
	Handled(name string, ends []string) (bool, error)
	// State returns a page of the state entries of a shard in key order.
	State(shard int, prefix, after string, limit int) ([]*v.StateEntry, error)
	// Change applies changes to the state of a shard, like ApplyState.
	Change(shard int, changes ...*v.StateChange) error
	// Forget removes an entry from the state of a shard if it is still the same one. The
	// versions of an entry begin again after its end, so its value counts too.
	Forget(shard int, entry *v.StateEntry) error
	// Now is the time by the clock that ends the grants of the Cell.
	Now() (time.Time, error)
	// Known tells whether there is anything of a subscriber.
	Known(name string) (bool, error)
	// SetLanes gives every lane of a started group a contract, and stops or
	// allows new grants and renewals. Failures count in a new generation.
	SetLanes(name, contractID string, frozen bool) error
	// Fence ends the grants of a frozen group. It ends none and returns false
	// while one of them has not expired.
	Fence(name string) (bool, error)
	// Unresolved tells whether an effect of a group has no known outcome.
	Unresolved(name string) (bool, error)
	// Fork starts a frozen group without failures or parked streams at the
	// position of another one. It takes the same events for delivered.
	Fork(from, to, contractID string) error
	// Drop removes a group that Fork started, with all that it has.
	Drop(name string) error
	// Owner returns the group of a processing ID, or nothing. SetOwner changes it.
	Owner(processingID string) (string, error)
	SetOwner(processingID, name string) error
	// Claim records the claims of one stream in the namespaces as they are. It
	// leaves out a stream that is deleted.
	Claim(*v.CommitAtomicRequest) error
	// StoreRows replaces the row of each stream unless a newer one is there. The
	// row is not outdated any more if the stream has its version. If it has a
	// later one, fill records that the row is outdated. Storage that detects
	// conflicts can leave the row outdated instead of waiting for a moment without
	// commands. A deleted stream has no row, also before its events are gone. The
	// rows have the name of the stored list, and the streams are in the order of
	// their IDs.
	StoreRows(streamType string, rows []*v.StreamRow, fill bool) error
	// Differ compares rows with the stored ones, all at one moment.
	Differ(streamType string, rows []*v.StreamRow) (Difference, error)
	Lanes
	Streams
}

// Difference is what a comparison of rows with the stored ones finds. A deleted
// stream is in none of them.
type Difference struct {
	// Different are the streams that have the version and another row, which is not
	// outdated.
	Different []string
	// Moved are the streams that have another version.
	Moved []string
	// Outdated counts the streams that have the version and an outdated row.
	Outdated uint32
}

// Store is what a Cell implements for the service.
type Store interface {
	// Read runs fn on one version of the records, again if needed.
	Read(ctx context.Context, fn func(Get) error) error
	// Update runs fn in one transaction, again if needed.
	Update(ctx context.Context, fn func(Tx) error) error
	// Exclude is Update for a transaction that decides about a stream from what
	// commands, workers and registrations write all the time.
	Exclude(ctx context.Context, fn func(Tx) error) error
	// Sweep erases what the Cell has of an Erased stream. It can go on where an
	// earlier call stopped.
	Sweep(ctx context.Context, ref store.StreamRef) error
	// DropClaims removes a page of the claims in a stored namespace.
	DropClaims(ctx context.Context, namespace string) (more bool, err error)
	// DropRows removes a page of a stored list.
	DropRows(ctx context.Context, list string) (more bool, err error)
	// Identity returns the source and its epoch.
	Identity() (source, epoch string)
}

// Service implements urdr.v1.CellEmissionService on a Store.
type Service struct{ store Store }

// NewService returns the service of one Cell.
func NewService(store Store) *Service { return &Service{store} }

const (
	stateKey     = "state"
	versionKey   = "version/"
	contractKey  = "contract/"
	operationKey = "operation/"
)

func load[M proto.Message](get Get, key string, m M) (found bool, err error) {
	data, err := get(key)
	if err != nil || data == nil {
		return false, err
	}
	if err := proto.Unmarshal(data, m); err != nil {
		return false, damaged(key)
	}
	return true, nil
}

func save(tx Tx, key string, m proto.Message) error {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return err
	}
	return tx.Put(key, data)
}

func damaged(key string) error {
	return connect.Errorf(connect.CodeDataLoss, "the emission record %q is missing or damaged", key)
}

func current(get Get) (*v.EmissionState, *v.EmissionContract, error) {
	state := new(v.EmissionState)
	found, err := load(get, stateKey, state)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return first(), new(v.EmissionContract), nil
	}
	contract, err := readContract(get, state.GetContractId())
	return state, contract, err
}

// stopped is current without writers. Every change locks the state first and
// then stops the writers, so that no two of them wait for each other.
func stopped(tx Tx) (*v.EmissionState, *v.EmissionContract, error) {
	state, active, err := current(tx.Get)
	if err != nil {
		return nil, nil, err
	}
	return state, active, tx.Stop()
}

func first() *v.EmissionState { return v.EmissionState_builder{Version: FirstVersion}.Build() }

func readContract(get Get, id string) (*v.EmissionContract, error) {
	contract := new(v.EmissionContract)
	if id == "" {
		return contract, nil
	}
	if found, err := load(get, contractKey+id, contract); err != nil || !found {
		return nil, cmpErr(err, damaged(contractKey))
	}
	if got, _, err := ContractID(contract); err != nil || got != id {
		return nil, damaged(contractKey)
	}
	return contract, nil
}

func cmpErr(err, other error) error {
	if err != nil {
		return err
	}
	return other
}

// install makes next the version of every shard.
func install(tx Tx, next *v.EmissionState) error {
	if err := save(tx, versionKey+fmt.Sprint(next.GetVersion()), next); err != nil {
		return err
	}
	if err := save(tx, stateKey, next); err != nil {
		return err
	}
	return tx.SetVersion(next.GetVersion())
}

// ReadEmission returns the active contract.
func (s *Service) ReadEmission(ctx context.Context, r *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error) {
	source, epoch := s.store.Identity()
	out := v.ReadEmissionResponse_builder{Source: source, SourceEpoch: epoch}.Build()
	err := s.store.Read(ctx, func(get Get) error {
		state, contract, err := current(get)
		if err != nil {
			return err
		}
		out.SetState(state)
		out.SetContract(contract)
		out.ClearOperation()
		if r.GetOperationId() == "" {
			return nil
		}
		op := new(v.EmissionOperation)
		found, err := load(get, operationKey+r.GetOperationId(), op)
		if found {
			out.SetOperation(op)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) checkEpoch(epoch string) error {
	if _, now := s.store.Identity(); epoch != now {
		return Changed()
	}
	return nil
}

// ExtendEmission adds to the contract what needs no operation.
func (s *Service) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	declared, err := Normalize(r.GetDeclared())
	if err != nil {
		return nil, err
	}
	out := new(v.ExtendEmissionResponse)
	// Only the second transaction holds back the writers. Its contract is
	// stored by then, however large it is.
	for {
		var id string
		err := s.store.Update(ctx, func(tx Tx) error {
			state, active, err := current(tx.Get)
			if err != nil {
				return err
			}
			next, err := extended(tx, state, active, declared, r.GetRunningLists(), r.GetStored())
			if err != nil {
				return err
			}
			id, err = keep(tx, next)
			if id == state.GetContractId() {
				out.SetState(state)
				out.SetContract(active)
				id = ""
			}
			return err
		})
		if err != nil || id == "" {
			return out, err
		}
		var installed bool
		err = s.store.Update(ctx, func(tx Tx) error {
			installed = false
			state, active, err := stopped(tx)
			if err != nil {
				return err
			}
			next, err := extended(tx, state, active, declared, r.GetRunningLists(), r.GetStored())
			if err != nil {
				return err
			}
			if got, _, err := ContractID(next); err != nil || got != id {
				return err // Something changed since. Store another contract first.
			}
			if err := retire(tx, active, next); err != nil {
				return err
			}
			state = proto.CloneOf(state)
			state.SetVersion(state.GetVersion() + 1)
			state.SetContractId(id)
			out.SetState(state)
			out.SetContract(next)
			installed = true
			return install(tx, state)
		})
		if err != nil || installed {
			return out, err
		}
	}
}

func extended(tx Tx, state *v.EmissionState, active, declared *v.EmissionContract, running []string, stored []*v.StoredCases) (*v.EmissionContract, error) {
	declared, err := owned(tx, active, declared)
	if err != nil {
		return nil, err
	}
	has := remembered(tx)
	next, err := extension(active, declared, has)
	if err != nil {
		return nil, err
	}
	waits := state.GetOperationId() != "" && !proto.Equal(next, active)
	if waits {
		next = proto.CloneOf(active)
	}
	// Lists have nothing to do with an operation.
	if err := addLists(next, declared, running, has); err != nil {
		return nil, err
	}
	// Neither have the events that commands may store already.
	if err := use(state, next, declared, stored); err != nil {
		return nil, err
	}
	switch {
	case !proto.Equal(next, active):
		return next, checkOwners(tx, active, next)
	case waits:
		return nil, closed("the emission contract")
	}
	return active, nil
}

// owned leaves out the stream types with required processing that nobody owns
// yet, or whose owner has a damaged lane. Their events would come before their
// owner. The rest of the App does not depend on that, so it goes on.
func owned(tx Tx, active, declared *v.EmissionContract) (*v.EmissionContract, error) {
	waiting := map[string]bool{}
	for _, r := range declared.GetRequired() {
		if len(pending(active, r)) == 0 {
			continue
		}
		err := checkOwner(tx, find(declared, r.GetStreamType()), r)
		if cellatomic.IsRestored(err) {
			return nil, err
		}
		if code := connect.CodeOf(err); code == connect.CodeFailedPrecondition || code == connect.CodeDataLoss {
			waiting[r.GetStreamType()] = true
		} else if err != nil {
			return nil, err
		}
	}
	if len(waiting) == 0 {
		return declared, nil
	}
	out := new(v.EmissionContract)
	for _, t := range declared.GetTypes() {
		if !waiting[t.GetStreamType()] {
			out.SetTypes(append(out.GetTypes(), t))
		}
	}
	for _, r := range declared.GetRequired() {
		if !waiting[r.GetStreamType()] {
			out.SetRequired(append(out.GetRequired(), r))
		}
	}
	out.SetLists(declared.GetLists())
	return out, nil
}

func keep(tx Tx, c *v.EmissionContract) (string, error) {
	id, data, err := ContractID(c)
	if err != nil || id == "" {
		return id, err
	}
	old, err := tx.Get(contractKey + id)
	if err != nil || old != nil {
		return id, err
	}
	return id, tx.Put(contractKey+id, data)
}

// remembered asks the storage once for each stream type.
func remembered(tx Tx) written {
	known := map[string]bool{}
	return func(typ string) (bool, error) {
		if has, ok := known[typ]; ok {
			return has, nil
		}
		has, err := tx.Written(typ)
		known[typ] = has
		return has, err
	}
}

// checkOwners verifies that every new obligation has the one group that the
// contract names, with a position and a handler for all of its cases.
func checkOwners(tx Tx, active, next *v.EmissionContract) error {
	owners := map[string]*v.RequiredProcessing{}
	for _, r := range next.GetRequired() {
		if r.GetUntilOperation() != 0 || r.GetContractId() == "" {
			continue
		}
		if id := r.GetProcessingId(); id != "" {
			if o := owners[id]; o != nil && o.GetSubscriber() != r.GetSubscriber() {
				return conflict("%s and %s own the same required processing", work(o), work(r))
			}
			owners[id] = r
		}
		if slices.ContainsFunc(active.GetRequired(), func(a *v.RequiredProcessing) bool { return proto.Equal(a, r) }) {
			continue
		}
		if err := checkOwner(tx, find(next, r.GetStreamType()), r); err != nil {
			return err
		}
	}
	return nil
}

func checkOwner(tx Tx, t *v.EmissionType, r *v.RequiredProcessing) error {
	g, err := tx.Group(r.GetSubscriber())
	if connect.CodeOf(err) == connect.CodeDataLoss {
		return connect.Errorf(connect.CodeDataLoss, "%s is required, but it needs repair: %s", work(r), message(err))
	}
	if err != nil {
		return err
	}
	if g == nil {
		return conflict("%s is required but has not started: run Migrate first", work(r))
	}
	handles := slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool {
		return !h.GetOptionalProcessing() && h.GetProcessingId() == r.GetProcessingId() && h.GetStreamType() == r.GetStreamType() && h.GetEventUnion() == t.GetEventUnion() &&
			!slices.ContainsFunc(r.GetCases(), func(name string) bool { return !slices.Contains(h.GetCases(), name) })
	})
	if cellstate.ContractID(g) != r.GetContractId() || !handles {
		return conflict("%s is required under a contract that the Cell does not have", work(r))
	}
	return nil
}

// BeginEmissionChange closes the affected events, and then finds the cut.
func (s *Service) BeginEmissionChange(ctx context.Context, r *v.BeginEmissionChangeRequest) (*v.BeginEmissionChangeResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	id := r.GetOperationId()
	if !cellatomic.ValidName(id) {
		return nil, invalid("an operation needs an ID")
	}
	declared, err := Normalize(r.GetDeclared())
	if err != nil {
		return nil, err
	}
	if err := checkGroups(r.GetGroups()); err != nil {
		return nil, err
	}
	var op *v.EmissionOperation
	for op == nil {
		var prepared string
		// Store the new contract before the writers have to wait.
		err := s.store.Update(ctx, func(tx Tx) error {
			known, _, p, err := begin(tx, id, declared, r)
			op, prepared = known, ""
			if err != nil || known != nil {
				return err
			}
			prepared, err = keep(tx, p.contract)
			return err
		})
		if err != nil {
			return nil, err
		}
		if op != nil {
			break
		}
		err = s.store.Update(ctx, func(tx Tx) error {
			op = nil
			if _, _, err := stopped(tx); err != nil {
				return err
			}
			known, state, p, err := begin(tx, id, declared, r)
			if err != nil || known != nil {
				op = known
				return err
			}
			if got, _, err := ContractID(p.contract); err != nil || got != prepared {
				return err
			}
			next := v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(),
				Closed: p.closed, ClosedNamespaces: p.rebuild, OperationNumber: state.GetOperationNumber() + 1, OperationId: id}.Build()
			op = v.EmissionOperation_builder{Id: id, Number: next.GetOperationNumber(), Stage: v.EmissionOperation_STAGE_CLOSING,
				ContractId: prepared, Closed: p.closed, Namespaces: p.rebuild, ClaimingTypes: p.claiming,
				Rebuilt: len(p.claiming) == 0, Draining: p.draining, Groups: p.groups, Version: next.GetVersion(), BegunAt: timestamppb.Now()}.Build()
			if err := save(tx, operationKey+id, op); err != nil {
				return err
			}
			if err := recordChange(tx, op, v.RunningOperation_STAGE_UNSPECIFIED, r.GetActor()); err != nil {
				return err
			}
			return install(tx, next)
		})
		if err != nil {
			return nil, err
		}
	}
	// The closure has committed. A slow writer is before the cut, or its
	// transaction conflicts with the closure.
	if op.GetStage() == v.EmissionOperation_STAGE_CLOSING {
		op, err = s.stage(ctx, v.EmissionStage_builder{SourceEpoch: r.GetSourceEpoch(), OperationId: id, Number: op.GetNumber(), Actor: r.GetActor()}.Build(),
			func(tx Tx, _ *v.EmissionState, op *v.EmissionOperation) error {
				if op.GetStage() != v.EmissionOperation_STAGE_CLOSING {
					return nil
				}
				ends, err := tx.Ends()
				if err != nil {
					return err
				}
				cut := make([]*v.EmissionCut, len(ends))
				for j, p := range ends {
					cut[j] = v.EmissionCut_builder{Shard: int32(j), Position: p}.Build()
				}
				op.SetCut(cut)
				op.SetStage(v.EmissionOperation_STAGE_CLOSED)
				return save(tx, operationKey+id, op)
			})
		if err != nil {
			return nil, err
		}
	}
	return v.BeginEmissionChangeResponse_builder{Operation: op}.Build(), nil
}

// begin returns the operation if it exists, or else what it would do.
func begin(tx Tx, id string, declared *v.EmissionContract, r *v.BeginEmissionChangeRequest) (*v.EmissionOperation, *v.EmissionState, *plan, error) {
	state, active, err := current(tx.Get)
	if err != nil {
		return nil, nil, nil, err
	}
	op := new(v.EmissionOperation)
	found, err := load(tx.Get, operationKey+id, op)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, key := range []string{switchKey, erasureKey} {
		if other, err := tx.Get(key + id); err != nil {
			return nil, nil, nil, err
		} else if other != nil {
			return nil, nil, nil, conflict("the operation %q did something else: use another ID", id)
		}
	}
	number := state.GetOperationNumber() + 1
	if found {
		if !running(op) {
			return op, state, nil, nil
		}
		number = op.GetNumber()
	} else if state.GetOperationId() != "" {
		return nil, nil, nil, conflict("the operation %q runs in this Cell: complete or abort it first", state.GetOperationId())
	}
	moves, err := readMoves(tx, r.GetGroups())
	if err != nil {
		return nil, nil, nil, err
	}
	p, err := change(active, declared, r.GetEnded(), moves, remembered(tx), number)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := moves.waits(planned{tx, moves}, p); err != nil {
		return nil, nil, nil, err
	}
	for _, m := range moves {
		p.groups = append(p.groups, v.GroupMove_builder{Change: m.change, FromContractId: cellstate.ContractID(m.from)}.Build())
	}
	// Lists can change while the operation runs. It takes them over at the end.
	p.contract.SetLists(nil)
	p.contract.SetListNumber(0)
	contract, _, err := ContractID(p.contract)
	if err != nil {
		return nil, nil, nil, err
	}
	if found {
		if contract != op.GetContractId() || !slices.EqualFunc(p.groups, op.GetGroups(), func(a, b *v.GroupMove) bool { return proto.Equal(a, b) }) {
			return nil, nil, nil, conflict("the operation %q started with other declarations: abort it and use another ID", id)
		}
		return op, state, nil, nil
	}
	if err := moves.free(tx, true); err != nil {
		return nil, nil, nil, err
	}
	return nil, state, p, checkOwners(planned{tx, moves}, active, p.contract)
}

// running tells whether the operation can still end either way.
func running(op *v.EmissionOperation) bool {
	switch op.GetStage() {
	case v.EmissionOperation_STAGE_CLOSING, v.EmissionOperation_STAGE_CLOSED, v.EmissionOperation_STAGE_FREEZING, v.EmissionOperation_STAGE_FROZEN:
		return true
	case v.EmissionOperation_STAGE_UNSPECIFIED, v.EmissionOperation_STAGE_ACTIVATED, v.EmissionOperation_STAGE_ABORTED:
	}
	return false
}

// stage runs fn on an operation after comparing the epoch, ID and number, and
// records a stage that fn stored. A late request of another operation changes
// nothing.
func (s *Service) stage(ctx context.Context, at *v.EmissionStage, fn func(Tx, *v.EmissionState, *v.EmissionOperation) error) (*v.EmissionOperation, error) {
	if err := s.checkEpoch(at.GetSourceEpoch()); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(at.GetOperationId()) {
		return nil, invalid("an operation needs an ID")
	}
	op := new(v.EmissionOperation)
	err := s.store.Update(ctx, func(tx Tx) error {
		proto.Reset(op)
		// Every transaction reads the state first, so that they can lock it.
		state, _, err := current(tx.Get)
		if err != nil {
			return err
		}
		found, err := load(tx.Get, operationKey+at.GetOperationId(), op)
		if err != nil {
			return err
		}
		if !found || op.GetNumber() != at.GetNumber() {
			return conflict("there is no operation %q with the number %d", at.GetOperationId(), at.GetNumber())
		}
		before := ChangeStage(op)
		if err := fn(tx, state, op); err != nil {
			return err
		}
		return recordChange(tx, op, before, at.GetActor())
	})
	if err != nil {
		return nil, err
	}
	return op, nil
}

// RebuildClaims records a page in the generations that the operation made.
func (s *Service) RebuildClaims(ctx context.Context, r *v.RebuildClaimsRequest) (*v.RebuildClaimsResponse, error) {
	total := 0
	for _, c := range r.GetClaims() {
		total += len(c.GetValues())
		if !cellatomic.ValidStream(c.GetStreamType(), c.GetStreamId()) || len(c.GetValues()) == 0 ||
			slices.ContainsFunc(c.GetValues(), func(value string) bool { return !cellatomic.ValidName(value) }) {
			return nil, invalid("a claim needs a stream and values")
		}
	}
	if total > cellatomic.MaxClaims {
		return nil, cellatomic.ClaimLimit()
	}
	if len(r.GetNextCursor()) > 4096 || !r.GetDone() && (r.GetNextCursor() == "" || r.GetNextCursor() == r.GetCursor()) {
		return nil, invalid("a page of claims needs a new cursor")
	}
	op, err := s.stage(ctx, r.GetStage(), func(tx Tx, _ *v.EmissionState, op *v.EmissionOperation) error {
		if op.GetStage() != v.EmissionOperation_STAGE_CLOSED {
			return conflict("the operation %q is not rebuilding claims", op.GetId())
		}
		if op.GetRebuildCursor() != r.GetCursor() || op.GetRebuilt() {
			// Another process went on, or the answer to this page got lost.
			return connect.NewError(connect.CodeAborted, "the rebuild of the claims has moved on")
		}
		for _, c := range r.GetClaims() {
			if !slices.Contains(op.GetNamespaces(), c.GetNamespace()) || !slices.Contains(op.GetClaimingTypes(), c.GetStreamType()) {
				return invalid("the operation %q does not rebuild the namespace %q for the stream type %q", op.GetId(), c.GetNamespace(), c.GetStreamType())
			}
			req := v.CommitAtomicRequest_builder{
				Decisions: []*v.CommitDecisionRequest{v.CommitDecisionRequest_builder{StreamType: c.GetStreamType(), StreamId: c.GetStreamId()}.Build()},
				Uniques:   []*v.UniqueChange{v.UniqueChange_builder{Namespace: cellatomic.StoredNamespace(c.GetNamespace(), op.GetNumber()), Claim: c.GetValues()}.Build()},
			}.Build()
			if err := tx.Claim(req); connect.CodeOf(err) == connect.CodeAlreadyExists {
				return connect.Errorf(connect.CodeAlreadyExists, "the stream %s-%s claims a value in the namespace %q that another stream has: change the data or the rule, and abort this operation",
					c.GetStreamType(), c.GetStreamId(), c.GetNamespace())
			} else if err != nil {
				return err
			}
		}
		op.SetRebuildCursor(r.GetNextCursor())
		op.SetRebuilt(r.GetDone())
		return save(tx, operationKey+op.GetId(), op)
	})
	if err != nil {
		return nil, err
	}
	return v.RebuildClaimsResponse_builder{Operation: op}.Build(), nil
}

// ActivateEmission changes the contract and opens the events in one transaction.
func (s *Service) ActivateEmission(ctx context.Context, r *v.ActivateEmissionRequest) (*v.ActivateEmissionResponse, error) {
	op, err := s.end(ctx, r.GetStage(), v.EmissionOperation_STAGE_ACTIVATED)
	if err != nil {
		return nil, err
	}
	return v.ActivateEmissionResponse_builder{Operation: op}.Build(), nil
}

// AbortEmission opens the events under the contract that is still active.
func (s *Service) AbortEmission(ctx context.Context, r *v.AbortEmissionRequest) (*v.AbortEmissionResponse, error) {
	op, err := s.end(ctx, r.GetStage(), v.EmissionOperation_STAGE_ABORTED)
	if err != nil {
		return nil, err
	}
	return v.AbortEmissionResponse_builder{Operation: op}.Build(), nil
}

func (s *Service) end(ctx context.Context, at *v.EmissionStage, last v.EmissionOperation_Stage) (*v.EmissionOperation, error) {
	var drop []string
	op, err := s.stage(ctx, at, func(tx Tx, state *v.EmissionState, op *v.EmissionOperation) error {
		drop = nil
		if op.GetStage() == last {
			return nil // The answer got lost.
		}
		if !running(op) {
			return conflict("the operation %q has already ended", op.GetId())
		}
		active, err := readContract(tx.Get, state.GetContractId())
		if err != nil {
			return err
		}
		next := v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(), OperationNumber: state.GetOperationNumber()}.Build()
		if last == v.EmissionOperation_STAGE_ACTIVATED {
			contract, err := readContract(tx.Get, op.GetContractId())
			if err != nil {
				return err
			}
			moves, err := operationMoves(tx, op)
			if err != nil {
				return err
			}
			if err := ready(tx, op, moves, active, contract); err != nil {
				return err
			}
			if err := moves.install(tx, contract); err != nil {
				return err
			}
			if err := giveUp(tx, moves, active, contract, op.GetNumber()); err != nil {
				return err
			}
			for _, t := range contract.GetTypes() {
				for _, c := range t.GetCases() {
					if k := caseOf(find(active, t.GetStreamType()), c.GetNumber()); k != nil {
						c.SetUnused(k.GetUnused())
					}
				}
			}
			contract.SetLists(active.GetLists())
			contract.SetListNumber(active.GetListNumber())
			id, err := keep(tx, contract)
			if err != nil {
				return err
			}
			next.SetContractId(id)
			for _, ns := range op.GetNamespaces() {
				drop = append(drop, cellatomic.StoredNamespace(ns, generationOf(active, ns)))
			}
		} else {
			if err := undo(tx, op); err != nil {
				return err
			}
			for _, ns := range op.GetNamespaces() {
				drop = append(drop, cellatomic.StoredNamespace(ns, op.GetNumber()))
			}
		}
		op.SetStage(last)
		op.SetVersion(next.GetVersion())
		if err := save(tx, operationKey+op.GetId(), op); err != nil {
			return err
		}
		return install(tx, next)
	})
	if err != nil {
		return nil, err
	}
	s.dropClaims(ctx, drop)
	return op, nil
}

func generationOf(c *v.EmissionContract, namespace string) uint64 {
	for _, g := range c.GetGenerations() {
		if g.GetNamespace() == namespace {
			return g.GetGeneration()
		}
	}
	return 0
}

// ready checks everything that the new contract relies on once more, in the
// transaction that activates it.
func ready(tx Tx, op *v.EmissionOperation, moves handover, active, next *v.EmissionContract) error {
	switch {
	case op.GetStage() == v.EmissionOperation_STAGE_CLOSING:
		return conflict("the operation %q has not found the end of every shard: begin it again", op.GetId())
	case len(moves) > 0 && (op.GetStage() != v.EmissionOperation_STAGE_FROZEN || !op.GetMoved()):
		return conflict("the operation %q has not taken over all work of its groups", op.GetId())
	}
	if err := drained(tx, op, active); err != nil {
		return err
	}
	if err := moves.free(tx, false); err != nil {
		return err
	}
	return checkOwners(planned{tx, moves}, active, next)
}

// drained checks that the former owners are done with everything before the
// cut, and that the claims are rebuilt.
func drained(tx Tx, op *v.EmissionOperation, active *v.EmissionContract) error {
	if !op.GetRebuilt() {
		return conflict("the claims in %s are not rebuilt", strings.Join(op.GetNamespaces(), ", "))
	}
	ends := make([]string, len(op.GetCut()))
	for _, c := range op.GetCut() {
		ends[c.GetShard()] = c.GetPosition()
	}
	// The error ends with what is damaged and says nothing about other records.
	damaged := func(name, do string, err error) error {
		if connect.CodeOf(err) != connect.CodeDataLoss {
			return err
		}
		return connect.Errorf(connect.CodeDataLoss, "cannot tell whether %q is done: %s, or abort the change: %s", name, do, message(err))
	}
	for _, name := range op.GetDraining() {
		g, err := tx.Group(name)
		if err != nil {
			return damaged(name, "repair only what is named here, also on a shard without events", err)
		}
		for _, r := range active.GetRequired() {
			if g != nil && r.GetSubscriber() == name && r.GetUntilOperation() == 0 && r.GetContractId() != "" && r.GetContractId() != cellstate.ContractID(g) {
				return conflict("%q has another contract than the processing that the change waits for: abort the change", name)
			}
		}
		done, err := tx.Handled(name, ends)
		if err != nil {
			// Group could read each record. What does not fit is not known.
			return damaged(name, "run the audit before you repair anything", err)
		}
		if g == nil || !done {
			return draining(name, op)
		}
	}
	return nil
}

// dropClaims frees the space of claims that no version refers to. It is
// optional: a namespace never comes back under the same generation.
func (s *Service) dropClaims(ctx context.Context, namespaces []string) {
	for _, ns := range namespaces {
		for {
			more, err := s.store.DropClaims(ctx, ns)
			if err != nil || !more {
				break
			}
		}
	}
}
