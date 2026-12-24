package urdrtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
)

// Destination makes handle an RPC that answers a urdr.CommandClient or a
// urdr.RemoteCommand as an application's command does, for a test without that
// application. handle runs once for each command ID, and its response or
// rejection is remembered in memory and sent with its Decision. An error whose
// code is not a decision (see Rejecting) is not remembered, so a request sent
// again runs handle again.
//
// The request that handle gets has no Resend. Destination panics when the
// messages lack a urdr.v1.Resend or a urdr.v1.Decision.
func Destination[C, R proto.Message](handle func(context.Context, C) (R, error)) func(context.Context, C) (R, error) {
	var request C
	var response R
	in, out := request.ProtoReflect().Descriptor(), response.ProtoReflect().Descriptor()
	if !decision.HasResend(in) || !decision.HasDecision(out) {
		panic(fmt.Sprintf("urdrtest: Destination needs a urdr.v1.Resend in %s and a urdr.v1.Decision in %s", in.FullName(), out.FullName()))
	}
	contract := v.CommandContract_builder{Source: "destination-" + rand.Text()[:8], Epoch: rand.Text(), Operation: string(in.FullName()), TargetRules: "test"}.Build()
	type answer struct {
		request  C
		response R
		rejected *connect.Error
		decision *v.Decision
	}
	var mu sync.Mutex
	answers := map[string]answer{}
	return func(ctx context.Context, req C) (R, error) {
		var none R
		r := decision.Resend(req)
		if r.GetSource() == "" {
			return none, decision.WithContract(cellatomic.WithReason(connect.NewError(connect.CodeFailedPrecondition, "fill in the request's resend"), cellatomic.ContractReason), contract)
		}
		if r.GetSource() != contract.GetSource() || r.GetEpoch() != contract.GetEpoch() {
			return none, connect.NewError(connect.CodeFailedPrecondition, "the request was prepared for another destination")
		}
		plain := proto.CloneOf(req)
		decision.ClearResend(plain)
		mu.Lock()
		defer mu.Unlock()
		a, ok := answers[r.GetCommandId()]
		switch {
		case ok && !proto.Equal(a.request, plain):
			return none, cellatomic.ReusedID()
		case !ok && r.GetLookupOnly():
			return none.ProtoReflect().Type().New().Interface().(R), nil
		case !ok:
			res, err := handle(ctx, proto.CloneOf(plain))
			a = answer{request: plain, response: res}
			d := v.Decision_builder{
				Source: contract.GetSource(), Epoch: contract.GetEpoch(), StreamType: "test", StreamId: "test", CommandId: r.GetCommandId(),
				Operation: contract.GetOperation(), InputDigest: r.GetInputDigest(), Outcome: v.Decision_OUTCOME_ACCEPTED, Versions: []uint64{1},
			}
			if err != nil {
				if !errors.As(err, &a.rejected) || !engine.IsDecision(a.rejected.Code()) {
					return none, err
				}
				d.Outcome = v.Decision_OUTCOME_REJECTED
			}
			a.decision = d.Build()
			answers[r.GetCommandId()] = a
		}
		if r.GetLookupOnly() {
			found := none.ProtoReflect().Type().New().Interface().(R)
			decision.Set(found, a.decision)
			return found, nil
		}
		if a.rejected != nil {
			return none, decision.Recorded(a.rejected, a.decision)
		}
		res := proto.CloneOf(a.response)
		decision.Set(res, a.decision)
		return res, nil
	}
}
