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

// RecordWork preserves the choices and tracked sends of this Action outside
// the backup. Register the same ledger on every owner before startup.
func (a *Action) RecordWork(ctx context.Context, ledger recovery.WorkLedger) error {
	r := a.r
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

func (r *Reactor) saveWork(ctx context.Context, key string, step *v.ActionStep, record *v.EffectRecord) error {
	if r == nil || r.workLedger == nil {
		return nil
	}
	w := recovery.ActionWork{Ledger: r.contract.GetWorkLedger(), Source: r.app.cell.PositionInfo().GetSource(), Subscriber: r.name, Contract: cellstate.ContractID(r.contract), Key: key, Step: step, Effect: record}
	if record.HasDecision() {
		// The reply to starting the attempt may have been lost before it was copied.
		w.Effect = proto.CloneOf(record)
		w.Effect.ClearDecision()
		if err := r.workLedger.RecordWork(ctx, w); err != nil {
			return err
		}
		w.Effect = record
	}
	return r.workLedger.RecordWork(ctx, w)
}
