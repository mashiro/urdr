package urdr

import (
	"context"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// RecordWork implements operator.Group.
func (r *reactor) RecordWork(ctx context.Context, ledger recovery.WorkLedger) error {
	r.app.register("recording work for " + r.name)
	if ledger == nil || r.workLedger != nil {
		panic("urdr: RecordWork needs one ledger per Action")
	}
	id, err := ledger.Identity(ctx)
	if err != nil {
		return err
	}
	if !cellatomic.ValidName(id) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid work ledger identity")
	}
	r.contract.SetWorkLedger(id)
	r.workLedger = ledger
	return nil
}

// saveWork copies what the Cell holds now. A decision stands without the start
// of its attempt, which the ledger can have missed.
func (r *reactor) saveWork(ctx context.Context, key string, step *v.ActionStep, record *v.EffectRecord) error {
	if r == nil || r.workLedger == nil {
		return nil
	}
	w := recovery.ActionWork{Group: proto.CloneOf(r.contract), Ledger: r.contract.GetWorkLedger(), Source: r.app.cell.PositionInfo().GetSource(), Subscriber: r.name, Contract: cellstate.ContractID(r.contract), Key: key, Step: step, Effect: record}
	return r.workLedger.RecordWork(ctx, w)
}

// ConfirmWork implements operator.Remote.
func (c remoteOperator[C, R]) ConfirmWork(ctx context.Context, ledger recovery.WorkLedger, source, key string) (*v.Decision, error) {
	last, err := recovery.FindWork(ctx, ledger, source, key)
	if err != nil {
		return nil, err
	}
	send := last.Effect.GetSend()
	req := v.RecordEffectRequest_builder{Subscriber: last.Subscriber, SourceEpoch: "recovery", GrantId: "recovery", Send: send, Decision: last.Effect.GetDecision()}.Build()
	if send == nil || cellstate.EffectKey(send) != key || cellstate.CheckEffect(req) != nil {
		return nil, connect.NewError(connect.CodeDataLoss, "inconsistent send history")
	}
	if send.GetDestination() != c.name || send.GetProcedure() != c.client.procedure {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the send has a different destination or procedure")
	}
	if last.Effect.HasDecision() {
		return last.Effect.GetDecision(), nil
	}
	d, err := c.lookupWork(ctx, last.Effect.GetSend())
	if err != nil {
		return nil, err
	}
	// A decision in the ledger is immutable. Check the same limits as
	// RestoreWork before committing it, including an archived reply.
	req.SetDecision(d)
	if err := cellstate.CheckEffect(req); err != nil {
		return nil, err
	}
	last.Effect = proto.CloneOf(last.Effect)
	last.Effect.SetDecision(d)
	if err := ledger.RecordWork(ctx, last); err != nil {
		return nil, err
	}
	return d, nil
}
