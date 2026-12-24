package cellstate

import (
	"math"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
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
		if review.Epoch != report.Epoch || review.Ledger != ledger || review.Done < 0 || review.Done > review.Count || review.Digest == "" {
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
}

// ResolvePending removes only the send that gained a decision.
func (r WorkRepair) ResolvePending(p PendingEffects, position string) (PendingEffects, error) {
	return p.resolved(position)
}

func workConflict() error {
	return connect.NewError(connect.CodeFailedPrecondition, "Action work conflicts with the isolated backup")
}

// RepairWork validates one page against the history, owner and previous pages.
// An event deleted in the backup has an empty stream type.
func RepairWork(page recovery.WorkPage, source, epoch string, get WorkState, owner func(string) (string, error), event func(string) (int, string, error)) (*WorkRepair, error) {
	src, next := page.Review()
	if src != source || next.Epoch != epoch || next.Operation == "" {
		return nil, workConflict()
	}
	key := reviewKey(epoch, next.Ledger)
	mark, err := get(0, key)
	if err != nil {
		return nil, err
	}
	if mark.GetVersion() != 0 {
		var last recovery.WorkReview
		if err := Decode(mark, &last); err != nil {
			return nil, err
		}
		done := last.Done
		last.Done = next.Done
		if last != next {
			return nil, workConflict()
		}
		if done >= next.Done {
			return nil, nil
		}
		if done+1 != next.Done {
			return nil, workConflict()
		}
	} else if next.Done > 1 {
		return nil, workConflict()
	}
	change := &WorkRepair{Progress: v.StateEntry_builder{Key: key, Version: mark.GetVersion() + 1, Value: Put(key, next, Any).GetValue()}.Build()}
	if next.Count == 0 {
		return change, nil
	}
	w := page.Entry()
	step, record := w.Step, w.Effect
	req := v.RecordEffectRequest_builder{Subscriber: w.Subscriber, SourceEpoch: epoch, GrantId: "recovery", Step: step, Send: record.GetSend(), Decision: record.GetDecision()}.Build()
	if CheckEffect(req) != nil || ActionKey(req) != w.Key || w.Ledger != next.Ledger {
		return nil, workConflict()
	}
	j, stream, err := event(w.Position())
	if err != nil {
		return nil, err
	}
	if stream == "" {
		return change, nil
	}
	change.Shard = j
	// A split can put the processing ID in a different group on either
	// side of the backup. Check both contracts against the same event and
	// ledger. An unresolved attempt cannot cross a handover.
	id := record.GetSend().GetProcessingId()
	if step != nil {
		id = step.GetProcessingId()
	}
	if ContractID(w.Group) != w.Contract || w.Group.GetWorkLedger() != w.Ledger || !Processes(w.Group, id, stream) {
		return nil, workConflict()
	}
	name, err := owner(id)
	if err != nil {
		return nil, err
	}
	if name == "" {
		return nil, workConflict()
	}
	saved, err := get(0, ContractKey(name))
	if err != nil {
		return nil, err
	}
	g, err := readContract(name, saved)
	if err != nil {
		return nil, err
	}
	if g.GetWorkLedger() != w.Ledger || !Processes(g, id, stream) {
		return nil, workConflict()
	}
	old, err := get(j, w.Key)
	if err != nil {
		return nil, err
	}
	var message proto.Message
	version := uint64(1)
	if step != nil {
		if old.GetVersion() != 0 {
			prior := new(v.ActionStep)
			if old.GetVersion() != 1 || proto.Unmarshal(old.GetValue(), prior) != nil || !proto.Equal(step, prior) {
				return nil, workConflict()
			}
			return change, nil
		}
		message = step
	} else {
		if !record.HasDecision() || record.GetAttempt() >= math.MaxInt64 {
			return nil, workConflict()
		}
		prior, err := ReadEffect(old)
		if err != nil {
			return nil, err
		}
		open, err := get(j, SendMarker(record.GetSend()))
		if err != nil {
			return nil, err
		}
		if prior != nil && !prior.HasDecision() {
			var pending outstanding
			if name != w.Subscriber || ContractID(g) != w.Contract || !proto.Equal(prior.GetSend(), record.GetSend()) || prior.GetAttempt() > record.GetAttempt() ||
				Decode(open, &pending) != nil || pending.Subscriber != w.Subscriber || pending.Attempt != prior.GetAttempt() {
				return nil, workConflict()
			}
			change.Resolve = true
		} else if open.GetVersion() != 0 {
			return nil, workConflict()
		} else if prior != nil {
			if !proto.Equal(prior, record) {
				return nil, workConflict()
			}
			return change, nil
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
