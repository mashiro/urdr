package cellstate

import (
	"crypto/sha256"
	"fmt"
	"math"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// ActionStepPrefix identifies steps shared across Action deployments.
const ActionStepPrefix = "step/%00"

// ActionStepRoot separates processing IDs from all escaped group names.
// Hashing the ID bounds the key even when every byte needs escaping.
func ActionStepRoot(id string) string {
	return ActionStepPrefix + fmt.Sprintf("%x/", sha256.Sum256([]byte(id)))
}

// ActionPosition is the event in the grant that owns a send or step.
func ActionPosition(r *v.RecordEffectRequest) string {
	if r.HasStep() {
		return r.GetStep().GetPosition()
	}
	return r.GetSend().GetPosition()
}

// ActionKey names the only result a request under this grant can change.
func ActionKey(r *v.RecordEffectRequest) string {
	if !r.HasStep() {
		return EffectKey(r.GetSend())
	}
	s := r.GetStep()
	var variant uint64
	if s.HasItem() && len(s.GetItem()) == 0 {
		variant = math.MaxUint64
	}
	key := idempotency.Key(s.GetPosition(), s.GetProcessingId(), string(s.GetItem()), variant, s.GetName())
	return ActionStepRoot(s.GetProcessingId()) + s.GetPosition() + "/" + key
}

// Begins returns what the Cell records for a send of which it has no record in
// current yet, or nil. If a command was decided for the effect, the Cell answers
// with that instead (RecordEffectResponse.decided).
func Begins(current *v.StateEntry, r *v.RecordEffectRequest) *v.CommitDecisionRequest {
	if r.HasStep() || r.HasDecision() || r.GetAfter() != 0 || current.GetVersion() != 0 {
		return nil
	}
	return cellatomic.SentEffect(r.GetSend())
}

func checkStep(r *v.RecordEffectRequest) error {
	s := r.GetStep()
	if r.HasSend() || r.GetAfter() != 0 || r.HasDecision() || !cellatomic.ValidName(s.GetProcessingId()) || !cellatomic.ValidName(s.GetName()) || s.GetPosition() == "" ||
		(s.GetResultType() != "" && !protoreflect.FullName(s.GetResultType()).IsValid()) || (s.GetResultType() == "" && len(s.GetValue()) != 0) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid Action step")
	}
	if proto.Size(s) > 64<<10 {
		return connect.NewError(connect.CodeResourceExhausted, "an Action step exceeds 64 KiB")
	}
	return nil
}

// stepTypeReason marks the error of StepTypeError, also across an RPC.
const stepTypeReason = "STEP_RESULT_TYPE"

// StepTypeError refuses a step that was recorded with another type of result. An
// empty type is a step without one.
func StepTypeError(name, recorded, asked string) error {
	with := func(typ string) string {
		if typ == "" {
			return "without a result"
		}
		return fmt.Sprintf("with a result of type %q", typ)
	}
	return cellatomic.WithReason(connect.Errorf(connect.CodeFailedPrecondition,
		"the step %q was recorded %s, and this release runs it %s: keep the recorded type and convert the result in the handler; the event waits for a release that does", name, with(recorded), with(asked)), stepTypeReason)
}

// IsStepType reports whether err is of StepTypeError.
func IsStepType(err error) bool { return cellatomic.HasReason(err, stepTypeReason) }

func recordStep(current *v.StateEntry, r *v.RecordEffectRequest) (*v.RecordEffectResponse, *v.StateEntry, error) {
	s := r.GetStep()
	out := new(v.RecordEffectResponse)
	if current.GetVersion() != 0 {
		stored := new(v.ActionStep)
		if current.GetVersion() != 1 || proto.Unmarshal(current.GetValue(), stored) != nil || !stored.HasValue() || stored.GetName() != s.GetName() || stored.GetProcessingId() != s.GetProcessingId() ||
			stored.GetPosition() != s.GetPosition() || stored.HasItem() != s.HasItem() || string(stored.GetItem()) != string(s.GetItem()) {
			return nil, nil, connect.NewError(connect.CodeDataLoss, "invalid stored Action step")
		}
		if stored.GetResultType() != s.GetResultType() {
			return nil, nil, StepTypeError(s.GetName(), stored.GetResultType(), s.GetResultType())
		}
		out.SetStepValue(stored.GetValue())
		return out, nil, nil
	}
	pos, err := store.ParsePosition(s.GetPosition())
	if err != nil || pos.Epoch != r.GetSourceEpoch() {
		return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "reconcile the missing step from before the restore")
	}
	if !s.HasValue() {
		return out, nil, nil
	}
	raw, err := proto.Marshal(s)
	if err != nil {
		return nil, nil, err
	}
	out.SetStepValue(s.GetValue())
	return out, v.StateEntry_builder{Key: ActionKey(r), Version: 1, Value: raw}.Build(), nil
}
