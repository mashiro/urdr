package urdr

import (
	"context"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// RecordSkips keeps operator and automatic skips outside the Cell backup.
// Register the same ledger on every owner of these processing IDs. The
// contract holds its identity, so the Cell refuses another one.
func (a *Action) RecordSkips(ctx context.Context, ledger recovery.ActionSkipLedger) error {
	r := a.r
	r.app.register("recording skips for " + r.name)
	if ledger == nil || r.actionLedger != nil {
		panic("urdr: RecordSkips needs one ledger per Action")
	}
	if err := r.pinSkips(ctx, ledger); err != nil {
		return err
	}
	r.actionLedger = ledger
	return nil
}

// pinSkips puts the identity of the skip ledger into the contract.
func (r *Reactor) pinSkips(ctx context.Context, ledger interface {
	Identity(context.Context) (string, error)
}) error {
	id, err := ledger.Identity(ctx)
	if err != nil {
		return err
	}
	if !cellatomic.ValidName(id) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid skip ledger identity")
	}
	r.contract.SetSkipLedger(id)
	r.skipIdentity = ledger.Identity
	return nil
}

func (r *Reactor) requestSkip(ctx context.Context, req *v.SkipFailureRequest) error {
	c := r.app.cell
	if r.actionLedger == nil {
		_, err := c.SkipFailure(ctx, req)
		return err
	}
	if err := r.app.refuseFormer(ctx); err != nil {
		return err
	}
	req.SetSourceEpoch(c.Epoch())
	return cellstate.SkipAction(ctx, c, c.PositionInfo().GetSource(), r.contract, req, r.actionLedger)
}

type skippedHandler struct{ position, processing string }
type skipIndex map[skippedHandler]bool

// loadActionSkips reads the ledger once at registration. A restore can
// erase the Cell's skip marks and change the owner of a processing ID.
func (r *Reactor) loadActionSkips(ctx context.Context) error {
	if r.actionLedger == nil {
		return nil
	}
	id, err := r.actionLedger.Identity(ctx)
	if err != nil {
		return err
	}
	if id != r.contract.GetSkipLedger() {
		return cellstate.ProtectedGroup()
	}
	c := r.app.cell
	source, epoch := c.PositionInfo().GetSource(), c.Epoch()
	handlers := map[string]bool{}
	for _, h := range r.contract.GetHandlers() {
		handlers[h.GetProcessingId()] = true
	}
	index := skipIndex{}
	err = r.actionLedger.VisitActionSkips(ctx, id, func(s recovery.ActionSkip, confirmed bool) error {
		if s.Source != source || s.Epoch == epoch {
			return nil
		}
		for _, id := range s.Processing {
			if !handlers[id] {
				continue
			}
			if !confirmed {
				return connect.Errorf(connect.CodeFailedPrecondition, "resolve Action skip %q for processing ID %q before restarting", s.Operation, id)
			}
			index[skippedHandler{s.Position, id}] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.restoredSkips.Store(&index)
	return nil
}

func (r *Reactor) prohibited(position, processing string) bool {
	index := r.restoredSkips.Load()
	return index != nil && (*index)[skippedHandler{position, processing}]
}
