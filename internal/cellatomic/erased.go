package cellatomic

import (
	"errors"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Erased refuses a replay after checking the operation, input and both targets.
// Only an explicit lookup can reconcile its decision. Keep the rejection and
// token out of both the reply and the error.
func Erased(r *v.LookupDecisionRequest, epoch string, versions []uint64, rejected bool) error {
	if !r.GetPrepared() || !r.GetReconcileErased() {
		return Deleted()
	}
	proof := v.ErasedDecision_builder{Epoch: epoch, Versions: versions, Rejected: rejected}.Build()
	detail, err := connectproto.NewErrorDetail(proof)
	if err != nil {
		return Deleted()
	}
	return Deleted().WithDetail(detail)
}

// ErasedProof reads the proof from a Cell's refusal. It is never a decision
// attached to an application error.
func ErasedProof(err error) *v.ErasedDecision {
	if !IsDeleted(err) {
		return nil
	}
	e, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return nil
	}
	proof := new(v.ErasedDecision)
	for _, d := range e.Details() {
		if d.Type == string(proof.ProtoReflect().Descriptor().FullName()) && proto.Unmarshal(d.Value, proof) == nil {
			return proof
		}
	}
	return nil
}
