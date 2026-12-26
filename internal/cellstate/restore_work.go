package cellstate

import (
	"math"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/recovery"
)

// WorkState reads one entry from a transaction during isolation.
type WorkState func(shard int, key string) (*v.StateEntry, error)

func reviewKey(epoch, ledger string) string {
	return EffectPrefix + "restore/" + epoch + "/" + Component(ledger)
}

// InspectWork adds each ledger once. A new epoch needs a fresh reconciliation.
func InspectWork(report *recovery.Report, name string, entry *v.StateEntry, get WorkState) error {
	g, err := readContract(name, entry)
	if err != nil {
		return err
	}
	ledger := g.GetWorkLedger()
	if ledger == "" {
		return nil
	}
	if _, ok := report.Work[ledger]; ok {
		return nil
	}
	mark, err := get(0, reviewKey(report.Epoch, ledger))
	if err != nil {
		return err
	}
	var review recovery.WorkReview
	if mark.GetVersion() > 0 {
		if err := Decode(mark, &review); err != nil {
			return err
		}
		if review.Epoch != report.Epoch || review.Ledger != ledger || review.Done < 0 || review.Done > review.Count || review.Reconciled < 0 || review.Reconciled > review.Done || review.Digest == "" {
			return damagedEffects()
		}
	}
	if report.Work == nil {
		report.Work = map[string]recovery.WorkReview{}
	}
	report.Work[ledger] = review
	return nil
}

// WorkRepair describes one transaction in an isolated Cell. If Resolve is
// true, remove the pending marker and reduce the count in the same write.
type WorkRepair struct {
	Progress, Record *v.StateEntry
	Shard            int
	Resolve          bool
	// Sent is set if the backup does not have the send at all. Write it as when
	// the send begins (Begins), but with the current time as its end, so that the
	// Cell removes it as soon as nobody asks for it any more. The retention is not
	// known here.
	Sent *v.CommitDecisionRequest
	// Waits is set with Sent if the one that sent is not in the backup, or neither has
	// the processing ID there nor has passed the event. It is then registered later,
	// and can handle the event from the beginning. The end of Sent counts only once
	// the processing ID has or had an owner with lanes that is not one of Holders.
	Waits bool
	// Holders are those with lanes in the backup that have the processing ID there, or
	// had it (IsolatedWork.Holders).
	Holders []string
}

// ResolvePending removes only the send that gained a decision.
func (r WorkRepair) ResolvePending(p PendingEffects, position string) (PendingEffects, error) {
	return p.resolved(position)
}

// WorkConflict refuses a ledger that says something else than the backup.
func WorkConflict() error {
	return connect.NewError(connect.CodeFailedPrecondition, "Action work conflicts with the isolated backup")
}

// IsolatedWork reads what one transaction needs to place an entry of a ledger.
type IsolatedWork struct {
	Log   logposition.Log
	State WorkState
	// Owner returns the subscriber that has a processing ID, or "".
	Owner func(processingID string) (string, error)
	// Event returns the shard and stream type of a retained event. One that
	// was deleted in the backup has an empty stream type.
	Event func(position string) (int, string, error)
	// Holders returns the owner of a processing ID and each subscriber that had it
	// until a release left its handler out. Progress tells whether a subscriber has
	// lanes, and whether it will not get an event any more. Both are nil for a Cell
	// that keeps every send.
	Holders  func(processingID string) ([]string, error)
	Progress func(subscriber, position string) (inCell, passed bool, err error)
}

// waits tells whether a subscriber that is registered later may ask for the send, and
// returns the holders in the Cell. The one that sent goes on from its own lanes. So if
// it has passed the event, or still holds the processing ID, the Cell knows how long
// it needs the send. The progress of any other holder proves nothing, because one
// whose handler was left out passes the event without reading the send.
func (c IsolatedWork) waits(w recovery.ActionWork) (bool, []string, error) {
	if c.Holders == nil {
		return false, nil, nil
	}
	in, passed, err := c.Progress(w.Subscriber, w.Position())
	if err != nil || in && passed {
		return false, nil, err
	}
	names, err := c.Holders(w.Effect.GetSend().GetProcessingId())
	if err != nil || in && slices.Contains(names, w.Subscriber) {
		return false, nil, err
	}
	var holders []string
	for _, name := range names {
		if in, _, err := c.Progress(name, w.Position()); err != nil {
			return false, nil, err
		} else if in {
			holders = append(holders, name)
		}
	}
	return true, holders, nil
}

// workPlace is where the backup has room for an entry.
type workPlace struct {
	gap recovery.WorkGap
	// shard and stream are those of the event, unless it is lost.
	shard  int
	stream string
	// owner and contract are those of the backup, unless it has none.
	owner    string
	contract *v.GroupContract
}

func (c IsolatedWork) place(w recovery.ActionWork) (at workPlace, err error) {
	req := v.RecordEffectRequest_builder{Subscriber: w.Subscriber, SourceEpoch: c.Log.Epoch(), GrantId: "recovery", Step: w.Step, Send: w.Effect.GetSend(), Decision: w.Effect.GetDecision()}.Build()
	id := w.Effect.GetSend().GetProcessingId()
	if w.Step != nil {
		id = w.Step.GetProcessingId()
	}
	if CheckEffect(req) != nil || ActionKey(req) != w.Key || ContractID(w.Group) != w.Contract || w.Group.GetWorkLedger() != w.Ledger ||
		!slices.ContainsFunc(w.Group.GetHandlers(), func(h *v.GroupHandler) bool { return h.GetProcessingId() == id }) {
		return at, WorkConflict()
	}
	lost, err := c.Log.Lost(w.Position())
	if err != nil {
		return at, err
	}
	if lost {
		at.gap = recovery.WorkEventLost
		return at, nil
	}
	if at.shard, at.stream, err = c.Event(w.Position()); err != nil || at.stream == "" {
		return at, err
	}
	// A split can put the processing ID in a different group on either
	// side of the backup. Check both contracts against the same event and
	// ledger. An unresolved attempt cannot cross a handover.
	if !Processes(w.Group, id, at.stream) {
		return at, WorkConflict()
	}
	if at.owner, err = c.Owner(id); err != nil {
		return at, err
	}
	if at.owner == "" {
		at.gap = recovery.WorkUnregistered
		return at, nil
	}
	saved, err := c.State(0, ContractKey(at.owner))
	if err != nil {
		return at, err
	}
	if at.contract, err = readContract(at.owner, saved); err != nil {
		return at, err
	}
	if !Processes(at.contract, id, at.stream) {
		return at, WorkConflict()
	}
	switch at.contract.GetWorkLedger() {
	case w.Ledger:
	case "": // The Action began to record its work after the backup.
		at.gap = recovery.WorkUnregistered
	default:
		return at, WorkConflict()
	}
	return at, nil
}

// CheckWork tells which gap the backup has for an entry.
func (c IsolatedWork) CheckWork(w recovery.ActionWork) (recovery.WorkGap, error) {
	at, err := c.place(w)
	return at.gap, err
}

// RepairWork validates one page against the history, owner and previous pages.
func (c IsolatedWork) RepairWork(page recovery.WorkPage) (*WorkRepair, error) {
	src, next := page.Review()
	epoch := c.Log.Epoch()
	if src != c.Log.PositionInfo().GetSource() || next.Epoch != epoch || next.Operation == "" {
		return nil, WorkConflict()
	}
	key := reviewKey(epoch, next.Ledger)
	mark, err := c.State(0, key)
	if err != nil {
		return nil, err
	}
	if mark.GetVersion() != 0 {
		var last recovery.WorkReview
		if err := Decode(mark, &last); err != nil {
			return nil, err
		}
		done, reconciled := last.Done, last.Reconciled
		last.Done, last.Reconciled = next.Done, 0
		if last != next {
			return nil, WorkConflict()
		}
		if done >= next.Done {
			return nil, nil
		}
		if done+1 != next.Done {
			return nil, WorkConflict()
		}
		next.Reconciled = reconciled
	} else if next.Done > 1 {
		return nil, WorkConflict()
	}
	var at workPlace
	w := page.Entry()
	if next.Count > 0 {
		if w.Ledger != next.Ledger {
			return nil, WorkConflict()
		}
		if at, err = c.place(w); err != nil {
			return nil, err
		}
		if at.gap != "" {
			if !page.Reconciled(at.gap) {
				return nil, WorkConflict()
			}
			next.Reconciled++
		}
	}
	change := &WorkRepair{Shard: at.shard, Progress: v.StateEntry_builder{Key: key, Version: mark.GetVersion() + 1, Value: Put(key, next, Any).GetValue()}.Build()}
	if at.stream == "" {
		return change, nil
	}
	step, record := w.Step, w.Effect
	old, err := c.State(at.shard, w.Key)
	if err != nil {
		return nil, err
	}
	var message proto.Message
	version := uint64(1)
	if step != nil {
		if old.GetVersion() != 0 {
			prior := new(v.ActionStep)
			if old.GetVersion() != 1 || proto.Unmarshal(old.GetValue(), prior) != nil || !proto.Equal(step, prior) {
				return nil, WorkConflict()
			}
			return change, nil
		}
		message = step
	} else {
		if !record.HasDecision() || record.GetAttempt() == 0 || record.GetAttempt() >= math.MaxInt64 {
			return nil, WorkConflict()
		}
		record = DecideSend(record, record.GetDecision())
		prior, err := ReadEffect(old)
		if err != nil {
			return nil, err
		}
		open, err := c.State(at.shard, SendMarker(record.GetSend()))
		if err != nil {
			return nil, err
		}
		if prior != nil && !prior.HasDecision() {
			var pending outstanding
			if at.owner != w.Subscriber || ContractID(at.contract) != w.Contract || !cellatomic.SameSend(prior.GetSend(), record.GetSend()) || prior.GetAttempt() > record.GetAttempt() ||
				Decode(open, &pending) != nil || pending.Subscriber != w.Subscriber || pending.Attempt != prior.GetAttempt() {
				return nil, WorkConflict()
			}
			change.Resolve = true
		} else if open.GetVersion() != 0 {
			return nil, WorkConflict()
		} else if prior != nil {
			if !proto.Equal(prior, record) {
				return nil, WorkConflict()
			}
			return change, nil
		}
		if prior == nil {
			change.Sent = cellatomic.SentEffect(record.GetSend())
			if change.Waits, change.Holders, err = c.waits(w); err != nil {
				return nil, err
			}
		}
		message = record
		version = record.GetAttempt() + 1
	}
	raw, err := proto.Marshal(message)
	if err != nil {
		return nil, err
	}
	change.Record = v.StateEntry_builder{Key: w.Key, Value: raw, Version: version}.Build()
	return change, nil
}
