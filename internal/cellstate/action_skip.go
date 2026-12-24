package cellstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/recovery"
)

// actionSkip keeps one identity across a lost answer, even after the
// failure and its unconsumed skip mark have both gone.
type actionSkip struct {
	ledger recovery.ActionSkipLedger
	group  *v.GroupContract
	record recovery.ActionSkip
	shard  int
}

func skipOperation(source, epoch, name, position string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(source+"\x00"+epoch+"\x00"+name+"\x00"+position)))
}

func (op *actionSkip) key() string { return "action-skip/" + op.record.Operation }

// SkipAction prepares the ledger entry before the same transaction that
// ordinary skips use to revoke the grant and check for unresolved effects.
func SkipAction(ctx context.Context, c Storage, source string, g *v.GroupContract, r *v.SkipFailureRequest, ledger recovery.ActionSkipLedger) error {
	pos := r.GetPosition()
	if pos == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a durable skip needs an exact position")
	}
	shard, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	s := recovery.ActionSkip{Source: source, Epoch: c.Epoch(), Group: r.GetSubscriber(), Position: pos, Actor: r.GetActor()}
	s.Operation = skipOperation(source, s.Epoch, s.Group, pos)
	op := &actionSkip{ledger: ledger, group: g, record: s, shard: shard}
	_, err = skip(ctx, c, r, op)
	return err
}

func (op *actionSkip) confirm(ctx context.Context, c Storage) (bool, error) {
	var stored recovery.ActionSkip
	n, err := Get(ctx, c, op.shard, op.key(), &stored)
	if err != nil || n == 0 {
		return false, err
	}
	s := op.record
	if n != 1 || stored.Operation != s.Operation || stored.Source != s.Source || stored.Epoch != s.Epoch || stored.Group != s.Group || stored.Position != s.Position || len(stored.Processing) == 0 {
		return false, connect.NewError(connect.CodeDataLoss, "invalid Action skip decision")
	}
	return true, op.ledger.FinishActionSkip(ctx, stored)
}

func skippable(g *v.GroupContract, f Failure) []string {
	var ids []string
	for _, h := range g.GetHandlers() {
		if h.GetStreamType() != f.Stream.Type || !slices.Contains(h.GetCases(), f.Case) {
			continue
		}
		if !h.GetOptionalProcessing() {
			return nil
		}
		ids = append(ids, h.GetProcessingId())
	}
	return ids
}

func (op *actionSkip) prepare(ctx context.Context, f Failure) error {
	op.record.Processing = skippable(op.group, f)
	if len(op.record.Processing) == 0 {
		return ProtectedGroup()
	}
	return op.ledger.PrepareActionSkip(ctx, op.record)
}

func validSkipDecision(r *v.ApplyStateRequest, change *v.StateChange, f Failure, audit Request, ids []string) bool {
	var s recovery.ActionSkip
	if json.Unmarshal(change.GetValue(), &s) != nil || s.Source == "" || s.Epoch == "" || s.Epoch != r.GetSourceEpoch() ||
		s.Group != audit.Name || s.Actor != audit.Actor || s.Position != f.Position || !slices.Equal(s.Processing, ids) ||
		s.Operation != audit.Operation || s.Operation != skipOperation(s.Source, s.Epoch, s.Group, s.Position) {
		return false
	}
	return !change.GetDelete() && change.GetIfVersion() == 0 && change.GetKey() == "action-skip/"+s.Operation &&
		bytes.Equal(change.GetValue(), Put(change.GetKey(), s, 0).GetValue())
}
