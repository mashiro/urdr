package cellstate

import (
	"math"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// EffectPrefix separates records that only a grant holder may change.
const EffectPrefix = "effect/"

// EffectKey indexes the immutable identity, independent of the group and destination.
func EffectKey(s *v.EffectSend) string {
	var variant uint64
	if s.HasItem() && len(s.GetItem()) == 0 {
		variant = math.MaxUint64
	}
	return EffectPrefix + idempotency.Key(s.GetPosition(), s.GetProcessingId(), string(s.GetItem()), variant, s.GetName())
}

// CheckEffect validates an attempt before the adapter looks up its grant.
func CheckEffect(r *v.RecordEffectRequest) error {
	if !cellatomic.ValidName(r.GetSubscriber()) || r.GetGrantId() == "" || len(r.GetGrantId()) > 8192 || r.GetSourceEpoch() == "" {
		return invalidSend()
	}
	if r.HasStep() {
		return checkStep(r)
	}
	return checkSend(r.GetSend(), r.GetDecision())
}

func invalidSend() error {
	return connect.NewError(connect.CodeInvalidArgument, "invalid tracked send or decision")
}

// validSend checks that a prepared command belongs to its effect.
func validSend(s *v.EffectSend) bool {
	fixed := s.GetResend()
	return cellatomic.ValidName(s.GetProcessingId()) && cellatomic.ValidName(s.GetName()) && s.GetPosition() != "" &&
		cellatomic.ValidName(s.GetDestination()) && s.GetProcedure() != "" && len(s.GetRequest()) > 0 &&
		fixed.GetSource() != "" && fixed.GetEpoch() != "" && fixed.GetOperation() != "" && fixed.GetTargetRules() != "" &&
		len(fixed.GetInputDigest()) == 32 && fixed.GetCommandId() == EffectKey(s)[len(EffectPrefix):]
}

// checkSend validates a send and, unless it is nil, the decision about it.
func checkSend(s *v.EffectSend, d *v.Decision) error {
	if !validSend(s) || d != nil && !decision.Matches(d, s.GetResend()) {
		return invalidSend()
	}
	if proto.Size(s) > 1<<20 || proto.Size(d) > 1<<20 {
		return connect.NewError(connect.CodeResourceExhausted, "a tracked send exceeds 1 MiB")
	}
	return nil
}

// ReadEffect decodes one immutable request and its current attempt. A fixed
// send has no attempts, and its record begins with the decision.
func ReadEffect(e *v.StateEntry) (*v.EffectRecord, error) {
	if e.GetVersion() == 0 && len(e.GetValue()) == 0 {
		return nil, nil
	}
	record := new(v.EffectRecord)
	if proto.Unmarshal(e.GetValue(), record) != nil || !record.HasSend() || record.GetAttempt() == 0 && !record.HasDecision() || EffectKey(record.GetSend()) != e.GetKey() ||
		record.HasDecision() && !decision.Matches(record.GetDecision(), record.GetSend().GetResend()) {
		return nil, connect.NewError(connect.CodeDataLoss, "invalid effect record")
	}
	version := record.GetAttempt()
	if record.HasDecision() {
		version++
	}
	if e.GetVersion() != version || version > math.MaxInt64 || version == 0 {
		return nil, connect.NewError(connect.CodeDataLoss, "invalid effect version")
	}
	return record, nil
}

// RecordEffect runs after the grant and ownership checks. A caller that lost
// the reply to a successful start learns of the attempt but never wins it twice.
func RecordEffect(current *v.StateEntry, r *v.RecordEffectRequest) (*v.RecordEffectResponse, *v.StateEntry, error) {
	if r.HasStep() {
		return recordStep(current, r)
	}
	record, err := ReadEffect(current)
	if err != nil {
		return nil, nil, err
	}
	if record != nil && !proto.Equal(record.GetSend(), r.GetSend()) {
		return nil, nil, otherSend()
	}
	if record != nil && record.GetAttempt() == 0 {
		return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "a fixed send has this effect")
	}
	out := v.RecordEffectResponse_builder{Record: record}.Build()
	if record.HasDecision() {
		if r.HasDecision() && !proto.Equal(r.GetDecision(), record.GetDecision()) {
			return nil, nil, otherDecision()
		}
		return out, nil, nil
	}
	if record.GetAttempt() != r.GetAfter() || record == nil && r.HasDecision() {
		if !r.HasDecision() && record != nil && r.GetAfter() < record.GetAttempt() {
			return out, nil, nil
		}
		return nil, nil, connect.NewError(connect.CodeAborted, "the effect attempt changed")
	}
	if !r.HasDecision() {
		// A restored backup may have lost the first request, later attempts,
		// or even the confirmation. Only a lookup may resolve surviving work.
		pos, err := store.ParsePosition(r.GetSend().GetPosition())
		if err != nil || pos.Epoch != r.GetSourceEpoch() {
			return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "reconcile this event from before the restore before sending")
		}
	}
	if current.GetVersion() >= math.MaxInt64 || !r.HasDecision() && current.GetVersion() == math.MaxInt64-1 {
		return nil, nil, connect.NewError(connect.CodeResourceExhausted, "effect attempts exhausted")
	}
	if record == nil {
		record = v.EffectRecord_builder{Send: r.GetSend()}.Build()
		out.SetRecord(record)
	}
	if r.HasDecision() {
		record.SetDecision(r.GetDecision())
	} else {
		record.SetAttempt(record.GetAttempt() + 1)
		out.SetStarted(true)
	}
	next, err := nextEffect(current, record)
	return out, next, err
}

func otherSend() error {
	return connect.NewError(connect.CodeFailedPrecondition, "the effect already has another request or destination")
}

func otherDecision() error {
	return connect.NewError(connect.CodeFailedPrecondition, "the effect already has another decision")
}

// nextEffect returns the entry of a record that got an attempt or its decision.
func nextEffect(current *v.StateEntry, record *v.EffectRecord) (*v.StateEntry, error) {
	data, err := proto.Marshal(record)
	if err != nil {
		return nil, err
	}
	return v.StateEntry_builder{Key: EffectKey(record.GetSend()), Version: current.GetVersion() + 1, Value: data}.Build(), nil
}
