package emission

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// Mark says what a stream allows.
type Mark = cellstate.StreamMark

const (
	Open   = cellstate.StreamOpen
	Closed = cellstate.StreamClosed
	Erased = cellstate.StreamErased
)

// Streams is what an erasure needs of one stream.
type Streams interface {
	Mark(ref store.StreamRef) (Mark, error)
	// SetMark conflicts with every command on the stream. No worker gets the
	// events of an Erased one any more, or can record work for them. Closed is only for a
	// stream that is Open, and Open for one that is Closed.
	SetMark(ref store.StreamRef, m Mark) error
	// Followers returns the subscribers that have a position on the shard of the
	// stream.
	Followers(ref store.StreamRef) ([]string, error)
	// Drained fails with FailedPrecondition while a subscriber is not done with
	// the stream, and otherwise forgets the failures of those that may miss it.
	// It checks what DeleteStream checks.
	Drained(r *v.DeleteStreamRequest) error
	// Unpark forgets the failures of every subscriber for the stream. Nobody
	// works on the storage.
	Unpark(ref store.StreamRef) error
	// ForgetSends takes the unresolved sends for events of the stream out of the
	// lanes of its shard and returns the positions of the events. Nobody works on
	// the storage.
	ForgetSends(ref store.StreamRef) (positions []string, err error)
	Shards() int
}

const (
	erasureKey  = "erasure/"
	erasuresKey = "erasures"
)

func undrained(format string, args ...any) error {
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition, format, args...), drainingReason)
}

func readRunning(get Get) (*v.RunningErasures, error) {
	all := new(v.RunningErasures)
	_, err := load(get, erasuresKey, all)
	return all, err
}

// runningErasures returns the operations that run, in the order of their
// beginning.
func runningErasures(get Get) ([]*v.StreamErasure, error) {
	all, err := readRunning(get)
	if err != nil {
		return nil, err
	}
	var out []*v.StreamErasure
	for _, r := range all.GetRunning() {
		op := new(v.StreamErasure)
		if found, err := load(get, erasureKey+r.GetOperationId(), op); err != nil || !found {
			return nil, cmpErr(err, damaged(erasureKey+r.GetOperationId()))
		}
		out = append(out, op)
	}
	return out, nil
}

func refOf(op interface {
	GetStreamType() string
	GetStreamId() string
}) store.StreamRef {
	return store.StreamRef{Type: op.GetStreamType(), ID: op.GetStreamId()}
}

func saveErasure(tx Tx, op *v.StreamErasure) error {
	return save(tx, erasureKey+op.GetOperationId(), op)
}

func handles(g *v.GroupContract, streamType string) bool {
	return g == nil || slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool { return h.GetStreamType() == streamType })
}

// acceptDuring keeps a subscriber out that would still get the events of a
// stream that is being erased. A subscriber without a contract may get any.
func acceptDuring(tx Tx, name string, g *v.GroupContract) error {
	all, err := readRunning(tx.Get)
	if err != nil {
		return err
	}
	for _, r := range all.GetRunning() {
		if handles(g, r.GetStreamType()) {
			return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable,
				"%q can only start after the erasure %q of a stream of the type %q ended, because it would still get its events", name, r.GetOperationId(), r.GetStreamType()), closedReason)
		}
	}
	return nil
}

// participants lists the tracked Views that apply the stream type, with every
// generation that has a position, whatever became of it.
func participants(tx Tx, ref store.StreamRef) ([]*v.ErasureParticipant, error) {
	names, err := tx.Followers(ref)
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	var out []*v.ErasureParticipant
	for _, name := range names {
		view, _, ok := cellstate.TrackedView(name)
		if !ok {
			continue
		}
		g, err := tx.Group(name)
		if err != nil {
			return nil, err
		}
		if !handles(g, ref.Type) {
			continue
		}
		i := slices.IndexFunc(out, func(p *v.ErasureParticipant) bool { return p.GetView() == view })
		if i < 0 {
			i = len(out)
			out = append(out, v.ErasureParticipant_builder{View: view, State: v.ErasureParticipant_STATE_LISTED}.Build())
		}
		out[i].SetGenerations(append(out[i].GetGenerations(), name))
	}
	slices.SortFunc(out, func(a, b *v.ErasureParticipant) int { return strings.Compare(a.GetView(), b.GetView()) })
	return out, nil
}

// timed names a scheduled command that the stream still has to do with, or
// returns nothing. The reservation of another one conflicts with this
// transaction, or finds the mark that it sets.
func timed(tx Tx, ref store.StreamRef) (string, error) {
	page, err := tx.State(store.Shard(ref, tx.Shards()), cellstate.TimedPrefix(ref), "", 1)
	if err != nil || len(page) == 0 {
		return "", err
	}
	n, operation, err := cellstate.TimedCommand(ref, page[0])
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s of the timer %q, with the key %q", n.GetCommand(), n.GetId(), operation), nil
}

// CheckDelete refuses to delete a stream past its erasure. A Cell calls it in
// the transaction of DeleteStream.
func CheckDelete(tx Tx, ref store.StreamRef) error {
	all, err := readRunning(tx.Get)
	if err != nil {
		return err
	}
	for _, r := range all.GetRunning() {
		if refOf(r) == ref {
			return conflict("the operation %q erases the stream %s: complete or abort it", r.GetOperationId(), ref)
		}
	}
	if all.GetRecordedOutside() {
		return conflict("the erasures of this Cell are recorded in a ledger: use ops.BeginErasure, or a restore would bring the stream %s back", ref)
	}
	if command, err := timed(tx, ref); err != nil {
		return err
	} else if command != "" {
		return conflict("the stream %s still has to do with a scheduled command, %s: let it run or cancel it", ref, command)
	}
	views, err := participants(tx, ref)
	if err != nil {
		return err
	}
	if len(views) > 0 {
		return conflict("the tracked View %q applies events of the stream %s: use ops.BeginErasure to erase them there too", views[0].GetView(), ref)
	}
	return nil
}

// eachView changes the state of every participant.
func eachView(tx Tx, op *v.StreamErasure, change func(*v.ViewState) error) error {
	for _, p := range op.GetParticipants() {
		state, err := readView(tx.Get, p.GetView())
		if err != nil {
			return err
		}
		if state == nil {
			return damaged(viewKey + p.GetView())
		}
		if err := change(state); err != nil {
			return err
		}
		if err := saveView(tx, state); err != nil {
			return err
		}
	}
	return nil
}

// BeginErasure closes a stream and lists who has to erase it.
func (s *Service) BeginErasure(ctx context.Context, r *v.BeginErasureRequest) (*v.BeginErasureResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	id, ref := r.GetOperationId(), refOf(r)
	if !cellatomic.ValidName(id) {
		return nil, invalid("an operation needs an ID")
	}
	if err := cellatomic.CheckDelete(v.DeleteStreamRequest_builder{StreamType: ref.Type, StreamId: ref.ID, Reactors: r.GetSubscribers(), IgnoredSubscribers: r.GetIgnoredSubscribers()}.Build()); err != nil {
		return nil, err
	}
	op := new(v.StreamErasure)
	err := s.store.Exclude(ctx, func(tx Tx) error {
		proto.Reset(op)
		_, contract, err := current(tx.Get)
		if err != nil {
			return err
		}
		found, err := load(tx.Get, erasureKey+id, op)
		if err != nil {
			return err
		}
		if found {
			if refOf(op) != ref || op.GetRecordedOutside() != r.GetRecordedOutside() {
				return conflict("the operation %q erases another stream, or only one of the two is recorded in a ledger: use another ID", id)
			}
			return nil
		}
		for _, key := range []string{operationKey, switchKey} {
			if other, err := tx.Get(key + id); err != nil {
				return err
			} else if other != nil {
				return conflict("the operation %q did something else: use another ID", id)
			}
		}
		all, err := readRunning(tx.Get)
		if err != nil {
			return err
		}
		if all.GetRecordedOutside() && !r.GetRecordedOutside() {
			return conflict("the erasures of this Cell are recorded in a ledger: give the App the same one (WithErasureLedger)")
		}
		if i := slices.IndexFunc(all.GetRunning(), func(r *v.RunningErasure) bool { return refOf(r) == ref }); i >= 0 {
			return conflict("the operation %q erases the stream %s already", all.GetRunning()[i].GetOperationId(), ref)
		}
		followers, err := tx.Followers(ref)
		if err != nil {
			return err
		}
		// Nobody can start during the operation, so it would never end.
		for _, name := range r.GetSubscribers() {
			if !slices.Contains(followers, name) && !slices.Contains(r.GetIgnoredSubscribers(), name) {
				return undrained("%q has not started yet, and could not start during the erasure: start it first", name)
			}
		}
		for _, need := range contract.GetRequired() {
			if need.GetStreamType() == ref.Type && need.GetUntilOperation() == 0 && slices.Contains(r.GetIgnoredSubscribers(), need.GetSubscriber()) {
				return conflict("%s is required, so the erasure cannot ignore it", work(need))
			}
		}
		_, epoch := s.store.Identity()
		proto.Merge(op, v.StreamErasure_builder{OperationId: id, Stage: v.StreamErasure_STAGE_PREPARING, StreamType: ref.Type, StreamId: ref.ID, Epoch: epoch,
			RecordedOutside: r.GetRecordedOutside(), Subscribers: r.GetSubscribers(), IgnoredSubscribers: r.GetIgnoredSubscribers(), BegunAt: timestamppb.Now()}.Build())
		views, err := participants(tx, ref)
		if err != nil {
			return err
		}
		op.SetParticipants(views)
		if err := eachView(tx, op, func(view *v.ViewState) error {
			if err := viewMoves(view); err != nil {
				return err
			}
			view.SetErasures(append(view.GetErasures(), id))
			return nil
		}); err != nil {
			return err
		}
		if m, err := tx.Mark(ref); err != nil {
			return err
		} else if m == Open {
			if err := tx.SetMark(ref, Closed); err != nil {
				return err
			}
		}
		all.SetRunning(append(all.GetRunning(), v.RunningErasure_builder{OperationId: id, StreamType: ref.Type, StreamId: ref.ID, Follows: all.GetEnded()}.Build()))
		all.SetRecordedOutside(r.GetRecordedOutside())
		if err := save(tx, erasuresKey, all); err != nil {
			return err
		}
		if err := recordErasure(tx, op, v.RunningOperation_STAGE_UNSPECIFIED, r.GetActor()); err != nil {
			return err
		}
		return saveErasure(tx, op)
	})
	if err != nil {
		return nil, err
	}
	return v.BeginErasureResponse_builder{Erasure: op}.Build(), nil
}

type update func(context.Context, func(Tx) error) error

// erasure runs fn on an operation in one transaction.
func (s *Service) erasure(ctx context.Context, epoch, id string, in update, fn func(Tx, *v.StreamErasure) error) (*v.StreamErasure, error) {
	if err := s.checkEpoch(epoch); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(id) {
		return nil, invalid("an operation needs an ID")
	}
	op := new(v.StreamErasure)
	err := in(ctx, func(tx Tx) error {
		proto.Reset(op)
		if _, _, err := current(tx.Get); err != nil {
			return err
		}
		found, err := load(tx.Get, erasureKey+id, op)
		if err != nil {
			return err
		}
		if !found {
			return connect.Errorf(connect.CodeNotFound, "there is no erasure %q", id)
		}
		return fn(tx, op)
	})
	if err != nil {
		return nil, err
	}
	return op, nil
}

func decided(op *v.StreamErasure) bool {
	return op.GetStage() == v.StreamErasure_STAGE_DECIDED || op.GetStage() == v.StreamErasure_STAGE_ERASED
}

// undecidable says why an operation cannot go on towards its decision.
func (s *Service) undecidable(op *v.StreamErasure) error {
	if op.GetStage() != v.StreamErasure_STAGE_PREPARING {
		return conflict("the erasure %q was aborted: use another ID", op.GetOperationId())
	}
	if _, now := s.store.Identity(); op.GetEpoch() != now {
		return conflict("the Cell was restored since the erasure %q began: abort it and use another ID", op.GetOperationId())
	}
	return nil
}

func participant(op *v.StreamErasure, view string) (*v.ErasureParticipant, error) {
	for _, p := range op.GetParticipants() {
		if p.GetView() == view {
			return p, nil
		}
	}
	return nil, conflict("the View %q takes no part in the erasure %q", view, op.GetOperationId())
}

// ReadyErasure records that a participant can erase the stream, and how.
func (s *Service) ReadyErasure(ctx context.Context, r *v.ReadyErasureRequest) (*v.ReadyErasureResponse, error) {
	op, err := s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
		p, err := participant(op, r.GetView())
		if err != nil {
			return err
		}
		if p.GetState() != v.ErasureParticipant_STATE_LISTED {
			if p.GetRebuild() != r.GetRebuild() {
				return conflict("the View %q takes part in the erasure %q in another way", r.GetView(), op.GetOperationId())
			}
			return nil
		}
		if err := s.undecidable(op); err != nil {
			return err
		}
		if r.GetRebuild() {
			if err := closeDependents(tx, op, r.GetView()); err != nil {
				return err
			}
		}
		p.SetRebuild(r.GetRebuild())
		p.SetState(v.ErasureParticipant_STATE_READY)
		return saveErasure(tx, op)
	})
	if err != nil {
		return nil, err
	}
	return v.ReadyErasureResponse_builder{Erasure: op}.Build(), nil
}

// useless tells whether an erasure has made the public generation of a View void.
// Nothing can be handled with it any more. It stays so during an erasure, which
// keeps a switch out.
func useless(view *v.ViewState) bool { return slices.Contains(view.GetVoid(), view.GetServing()) }

// closeDependents closes the events that would need the public generation of a
// View which the erasure makes useless. What is stored already can still use it.
// If it is useless already, these events wait for a rebuild anyway, and that has
// to wait for the end of the erasure.
func closeDependents(tx Tx, op *v.StreamErasure, view string) error {
	of, err := readView(tx.Get, view)
	if err != nil || useless(of) {
		return err
	}
	if err := tx.Stop(); err != nil {
		return err
	}
	state, contract, err := current(tx.Get)
	if err != nil {
		return err
	}
	if id := state.GetOperationId(); id != "" && id != op.GetOperationId() {
		return cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "the operation %q runs in this Cell: complete or abort it first", id), closedReason)
	}
	closed := &plan{closed: state.GetClosed()}
	if _, err := shutDependents(tx, contract, of, closed); err != nil {
		return err
	}
	number := op.GetNumber()
	if number == 0 {
		number = state.GetOperationNumber() + 1
		op.SetNumber(number)
	}
	return install(tx, v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(), Closed: closed.closed,
		OperationNumber: number, OperationId: op.GetOperationId()}.Build())
}

// shutDependents closes the events of the Actions that need the public
// generation of a View, and returns these Actions.
func shutDependents(tx Tx, contract *v.EmissionContract, view *v.ViewState, closed *plan) ([]string, error) {
	var out []string
	for _, name := range view.GetDependents() {
		g, err := tx.Group(name)
		if err != nil {
			return nil, err
		}
		if g == nil {
			return nil, conflict("%q depends on the View %q but has no position on some shard: run Migrate first", name, view.GetView())
		}
		handlers := needsPublic(g, view.GetView())
		if len(handlers) == 0 {
			continue // The evidence of any generation is enough.
		}
		out = append(out, name)
		for _, h := range handlers {
			closed.shutHandler(contract, h)
		}
	}
	return out, nil
}

// openDependents ends closeDependents.
func openDependents(tx Tx, op *v.StreamErasure) error {
	if op.GetNumber() == 0 {
		return nil
	}
	if err := tx.Stop(); err != nil {
		return err
	}
	state, _, err := current(tx.Get)
	if err != nil || state.GetOperationId() != op.GetOperationId() {
		return err
	}
	return install(tx, v.EmissionState_builder{Version: state.GetVersion() + 1, ContractId: state.GetContractId(), OperationNumber: state.GetOperationNumber()}.Build())
}

// DecideErasure commits to the erasure when nothing needs the stream any more.
func (s *Service) DecideErasure(ctx context.Context, r *v.DecideErasureRequest) (*v.DecideErasureResponse, error) {
	op, err := s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
		if decided(op) {
			return nil
		}
		if err := s.undecidable(op); err != nil {
			return err
		}
		if err := allAre(op, v.ErasureParticipant_STATE_READY, "is not ready for"); err != nil || op.GetNumber() == 0 || len(op.GetDrainThrough()) > 0 {
			return err
		}
		// The events were closed by another transaction. So these ends are behind
		// every event that needs a former generation, also one of a slow writer.
		ends, err := tx.Ends()
		if err != nil {
			return err
		}
		op.SetDrainThrough(ends)
		return saveErasure(tx, op)
	})
	if err != nil {
		return nil, err
	}
	if !decided(op) {
		if op, err = s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Exclude, func(tx Tx, op *v.StreamErasure) error { return s.decide(tx, op, r.GetActor()) }); err != nil {
			return nil, err
		}
	}
	if op.GetNumber() != 0 {
		// The writers of these events lock what the decision has locked, in
		// another order. So this is another transaction, and a repeated call
		// finishes it.
		if op, err = s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, openDependents); err != nil {
			return nil, err
		}
	}
	return v.DecideErasureResponse_builder{Erasure: op}.Build(), nil
}

func allAre(op *v.StreamErasure, state v.ErasureParticipant_State, lacks string) error {
	for _, p := range op.GetParticipants() {
		if p.GetState() < state {
			return undrained("the View %q %s the erasure %q", p.GetView(), lacks, op.GetOperationId())
		}
	}
	return nil
}

// ended picks the generations that get no more events, whatever their Views
// apply.
func ended(tx Tx, names []string) ([]string, error) {
	var out []string
	for _, name := range names {
		of, _, ok := cellstate.TrackedView(name)
		if !ok {
			continue
		}
		view, err := readView(tx.Get, of)
		if err != nil {
			return nil, err
		}
		if slices.Contains(view.GetRetired(), name) || slices.Contains(view.GetVoid(), name) {
			out = append(out, name)
		}
	}
	return out, nil
}

// needing returns the Actions that need the public generation of a View.
func needing(tx Tx, view *v.ViewState) ([]string, error) {
	var out []string
	for _, name := range view.GetDependents() {
		g, err := tx.Group(name)
		if err != nil {
			return nil, err
		}
		if len(needsPublic(g, view.GetView())) > 0 {
			out = append(out, name)
		}
	}
	return out, nil
}

func (s *Service) decide(tx Tx, op *v.StreamErasure, actor string) error {
	if decided(op) {
		return nil
	}
	if err := s.undecidable(op); err != nil {
		return err
	}
	if err := allAre(op, v.ErasureParticipant_STATE_READY, "is not ready for"); err != nil {
		return err
	}
	ref := refOf(op)
	followers, err := tx.Followers(ref)
	if err != nil {
		return err
	}
	// A participant erases in the tables of these too.
	ignored, err := ended(tx, append(followers, op.GetSubscribers()...))
	if err != nil {
		return err
	}
	ignored = append(ignored, op.GetIgnoredSubscribers()...)
	hint := ""
	if err := eachView(tx, op, func(view *v.ViewState) error {
		p, err := participant(op, view.GetView())
		if err != nil {
			return err
		}
		names, err := needing(tx, view)
		if err != nil {
			return err
		}
		if useless(view) {
			if len(names) > 0 {
				hint = fmt.Sprintf(". The View %q has no public generation. If %q needs it for an event of this stream, abort the erasure %q and rebuild the View first", view.GetView(), names, op.GetOperationId())
			}
			names = nil // Their other events wait for the rebuild.
		}
		if !p.GetRebuild() {
			return nil
		}
		for _, name := range names {
			if done, err := tx.Handled(name, op.GetDrainThrough()); err != nil {
				return err
			} else if !done {
				return undrained("%q still has events, also of other streams, that need the View %q as it is before the erasure %q", name, view.GetView(), op.GetOperationId())
			}
		}
		view.SetVoid(slices.Compact(slices.Sorted(slices.Values(append(view.GetVoid(), p.GetGenerations()...)))))
		return tx.Hold(p.GetGenerations())
	}); err != nil {
		return err
	}
	if err := tx.Drained(v.DeleteStreamRequest_builder{StreamType: ref.Type, StreamId: ref.ID, Reactors: op.GetSubscribers(), IgnoredSubscribers: ignored}.Build()); err != nil {
		if e, ok := err.(*connect.Error); ok && e.Code() == connect.CodeFailedPrecondition && cellatomic.ReasonOf(err) == "" {
			return undrained("%s%s", e.Message(), hint)
		}
		return err
	}
	if command, err := timed(tx, ref); err != nil {
		return err
	} else if command != "" {
		return undrained("the stream %s still has to do with a scheduled command, %s: cancel it or give up on it, or abort the erasure %q to let it run", ref, command, op.GetOperationId())
	}
	if err := tx.SetMark(ref, Erased); err != nil {
		return err
	}
	op.SetStage(v.StreamErasure_STAGE_DECIDED)
	if err := recordErasure(tx, op, v.RunningOperation_STAGE_PREPARING, actor); err != nil {
		return err
	}
	return saveErasure(tx, op)
}

// ConfirmErasure records that a participant has erased the stream.
func (s *Service) ConfirmErasure(ctx context.Context, r *v.ConfirmErasureRequest) (*v.ConfirmErasureResponse, error) {
	op, err := s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
		p, err := participant(op, r.GetView())
		if err != nil {
			return err
		}
		if !decided(op) {
			return conflict("the erasure %q is not decided", op.GetOperationId())
		}
		p.SetState(v.ErasureParticipant_STATE_ERASED)
		return saveErasure(tx, op)
	})
	if err != nil {
		return nil, err
	}
	return v.ConfirmErasureResponse_builder{Erasure: op}.Build(), nil
}

// FinishErasure erases the stream in the Cell and ends the operation.
func (s *Service) FinishErasure(ctx context.Context, r *v.FinishErasureRequest) (*v.FinishErasureResponse, error) {
	step := func(fn func(Tx, *v.StreamErasure) error) (*v.StreamErasure, error) {
		return s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
			if !decided(op) {
				return conflict("the erasure %q is not decided", op.GetOperationId())
			}
			if err := allAre(op, v.ErasureParticipant_STATE_ERASED, "has not finished"); err != nil {
				return err
			}
			return fn(tx, op)
		})
	}
	op, err := step(func(Tx, *v.StreamErasure) error { return nil })
	if err != nil {
		return nil, err
	}
	if op.GetStage() != v.StreamErasure_STAGE_ERASED {
		if !op.GetCellErased() {
			if err := s.store.Sweep(ctx, refOf(op)); err != nil {
				return nil, err
			}
		}
		op, err = step(func(tx Tx, op *v.StreamErasure) error {
			if op.GetStage() == v.StreamErasure_STAGE_ERASED {
				return nil
			}
			op.SetCellErased(true)
			return endErasure(tx, op, v.StreamErasure_STAGE_ERASED, r.GetActor())
		})
		if err != nil {
			return nil, err
		}
	}
	return v.FinishErasureResponse_builder{Erasure: op}.Build(), nil
}

// endErasure lets go on what the operation kept out. A caller that repeats an
// end adds nothing to the history.
func endErasure(tx Tx, op *v.StreamErasure, last v.StreamErasure_Stage, actor string) error {
	before := ErasureStage(op)
	if err := openDependents(tx, op); err != nil {
		return err
	}
	all, err := readRunning(tx.Get)
	if err != nil {
		return err
	}
	var follows []string
	all.SetRunning(slices.DeleteFunc(all.GetRunning(), func(r *v.RunningErasure) bool {
		found := r.GetOperationId() == op.GetOperationId()
		if found {
			follows = r.GetFollows()
		}
		return found
	}))
	if last == v.StreamErasure_STAGE_ERASED && op.GetRecordedOutside() {
		ended := slices.DeleteFunc(all.GetEnded(), func(id string) bool { return id == op.GetOperationId() || slices.Contains(follows, id) })
		all.SetEnded(append(ended, op.GetOperationId()))
	}
	if err := save(tx, erasuresKey, all); err != nil {
		return err
	}
	if err := eachView(tx, op, func(view *v.ViewState) error {
		view.SetErasures(slices.DeleteFunc(view.GetErasures(), func(id string) bool { return id == op.GetOperationId() }))
		return nil
	}); err != nil {
		return err
	}
	op.SetStage(last)
	if err := recordErasure(tx, op, before, actor); err != nil {
		return err
	}
	return saveErasure(tx, op)
}

// AbortErasure rules out the decision. The stream stays closed.
func (s *Service) AbortErasure(ctx context.Context, r *v.AbortErasureRequest) (*v.AbortErasureResponse, error) {
	op, err := s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
		if decided(op) {
			return conflict("the erasure %q is decided: complete it", op.GetOperationId())
		}
		if op.GetStage() != v.StreamErasure_STAGE_PREPARING {
			return nil
		}
		op.SetStage(v.StreamErasure_STAGE_ABORTING)
		if err := recordErasure(tx, op, v.RunningOperation_STAGE_PREPARING, r.GetActor()); err != nil {
			return err
		}
		return saveErasure(tx, op)
	})
	if err != nil {
		return nil, err
	}
	return v.AbortErasureResponse_builder{Erasure: op}.Build(), nil
}

// ReleaseErasure opens the stream after an abort.
func (s *Service) ReleaseErasure(ctx context.Context, r *v.ReleaseErasureRequest) (*v.ReleaseErasureResponse, error) {
	op, err := s.erasure(ctx, r.GetSourceEpoch(), r.GetOperationId(), s.store.Update, func(tx Tx, op *v.StreamErasure) error {
		if op.GetStage() == v.StreamErasure_STAGE_ABORTED {
			return nil
		}
		if op.GetStage() != v.StreamErasure_STAGE_ABORTING {
			return conflict("the erasure %q was not aborted", op.GetOperationId())
		}
		return release(tx, op, r.GetActor())
	})
	if err != nil {
		return nil, err
	}
	return v.ReleaseErasureResponse_builder{Erasure: op}.Build(), nil
}

func release(tx Tx, op *v.StreamErasure, actor string) error {
	m, err := tx.Mark(refOf(op))
	if err != nil {
		return err
	}
	if m == Closed { // It may have been deleted before the operation.
		if err := tx.SetMark(refOf(op), Open); err != nil {
			return err
		}
	}
	return endErasure(tx, op, v.StreamErasure_STAGE_ABORTED, actor)
}

// ReadErasure returns one operation, also after its end.
func (s *Service) ReadErasure(ctx context.Context, r *v.ReadErasureRequest) (*v.ReadErasureResponse, error) {
	if !cellatomic.ValidName(r.GetOperationId()) {
		return nil, invalid("an operation needs an ID")
	}
	_, epoch := s.store.Identity()
	var out *v.ReadErasureResponse
	err := s.store.Read(ctx, func(get Get) error {
		out = v.ReadErasureResponse_builder{SourceEpoch: epoch}.Build()
		op := new(v.StreamErasure)
		found, err := load(get, erasureKey+r.GetOperationId(), op)
		if found {
			out.SetErasure(op)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListErasures returns the operations that run.
func (s *Service) ListErasures(ctx context.Context, _ *v.ListErasuresRequest) (*v.ListErasuresResponse, error) {
	_, epoch := s.store.Identity()
	var out *v.ListErasuresResponse
	err := s.store.Read(ctx, func(get Get) error {
		all, err := readRunning(get)
		if err != nil {
			return err
		}
		out = v.ListErasuresResponse_builder{SourceEpoch: epoch, RecordedOutside: all.GetRecordedOutside(), ReconciledEpoch: all.GetReconciledEpoch()}.Build()
		erasures, err := runningErasures(get)
		out.SetErasures(erasures)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
