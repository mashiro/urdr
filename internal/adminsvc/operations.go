package adminsvc

import (
	"context"
	"fmt"
	"slices"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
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
		stage := v.RunningOperation_STAGE_CLOSING
		if op.GetStage() == v.EmissionOperation_STAGE_CLOSED {
			stage = v.RunningOperation_STAGE_CUT
		}
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_EMISSION_CHANGE, Id: op.GetId(), Stage: stage, Number: op.GetNumber(), BegunAt: op.GetBegunAt()}.Build())
	}
	if res.HasViewSwitch() {
		op := res.GetViewSwitch()
		stage := v.RunningOperation_STAGE_CLOSING
		switch op.GetStage() {
		case v.ViewSwitch_STAGE_CUT:
			stage = v.RunningOperation_STAGE_CUT
		case v.ViewSwitch_STAGE_PREPARED:
			stage = v.RunningOperation_STAGE_PREPARED
		}
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_VIEW_SWITCH, Id: op.GetId(), Stage: stage, Number: op.GetNumber(), View: op.GetView(), BegunAt: op.GetBegunAt()}.Build())
	}
	for _, o := range res.GetOmissions() {
		out = append(out, v.RunningOperation_builder{Kind: v.RunningOperation_KIND_VIEW_OMISSION, Id: o.GetOperationId(), Stage: v.RunningOperation_STAGE_RESERVED, View: o.GetView(), BegunAt: o.GetBegunAt()}.Build())
	}
	slices.SortStableFunc(out, func(a, b *v.RunningOperation) int { return a.GetBegunAt().AsTime().Compare(b.GetBegunAt().AsTime()) })
	return out, nil
}

// EnumName is the name of an enum value without the prefix, in lower case.
func EnumName(value fmt.Stringer, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(value.String(), prefix))
}
