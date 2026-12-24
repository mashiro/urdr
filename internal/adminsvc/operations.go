package adminsvc

import (
	"context"
	"fmt"
	"slices"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
)

// OperationsCell reads the audit and the running operations of a Cell.
type OperationsCell interface {
	ReadAudit(context.Context, *v.ReadAuditRequest) (*v.ReadAuditResponse, error)
	ReadOperations(context.Context, *v.ReadOperationsRequest) (*v.ReadOperationsResponse, error)
}

// Operations returns what runs in the Cell, the oldest first.
func Operations(ctx context.Context, c OperationsCell) ([]*v.RunningOperation, error) {
	res, err := c.ReadOperations(ctx, &v.ReadOperationsRequest{})
	if err != nil {
		return nil, err
	}
	var out []*v.RunningOperation
	if res.HasChange() {
		op := res.GetChange()
		out = append(out, v.RunningOperation_builder{Kind: emission.ChangeKind(op), Id: op.GetId(), Stage: emission.ChangeStage(op), Number: op.GetNumber(), BegunAt: op.GetBegunAt(), Groups: emission.ChangedGroups(op)}.Build())
	}
	if res.HasViewSwitch() {
		op := res.GetViewSwitch()
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_VIEW_SWITCH, Id: op.GetId(), Stage: emission.SwitchStage(op), Number: op.GetNumber(), View: op.GetView(), BegunAt: op.GetBegunAt()}.Build())
	}
	for _, o := range res.GetOmissions() {
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_VIEW_OMISSION, Id: o.GetOperationId(), Stage: v.RunningOperation_STAGE_RESERVED, View: o.GetView(), BegunAt: o.GetBegunAt()}.Build())
	}
	for _, o := range res.GetErasures() {
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_STREAM_ERASURE, Id: o.GetOperationId(), Stage: emission.ErasureStage(o),
			BegunAt: o.GetBegunAt(), StreamType: o.GetStreamType(), StreamId: o.GetStreamId()}.Build())
	}
	slices.SortStableFunc(out, func(a, b *v.RunningOperation) int { return a.GetBegunAt().AsTime().Compare(b.GetBegunAt().AsTime()) })
	return out, nil
}

// EnumName is the name of an enum value without the prefix, in lower case.
func EnumName(value fmt.Stringer, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(value.String(), prefix))
}
