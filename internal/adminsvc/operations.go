package adminsvc

import (
	"context"
	"fmt"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
)

// OperationsCell reads the audit and the running operations of a Cell.
type OperationsCell interface {
	ReadAudit(context.Context, *v.ReadAuditRequest) (*v.ReadAuditResponse, error)
	ReadOperations(context.Context, *v.ReadOperationsRequest) (*v.ReadOperationsResponse, error)
}

// Operations returns what runs in the Cell.
func Operations(ctx context.Context, c OperationsCell) ([]*v.RunningOperation, error) {
	res, err := c.ReadOperations(ctx, &v.ReadOperationsRequest{})
	if err != nil {
		return nil, err
	}
	if !res.HasChange() {
		return nil, nil
	}
	op := res.GetChange()
	return []*v.RunningOperation{v.RunningOperation_builder{
		Kind: emission.ChangeKind(op), Id: op.GetId(), Stage: emission.ChangeStage(op), Number: op.GetNumber(), BegunAt: op.GetBegunAt(), Groups: emission.ChangedGroups(op),
	}.Build()}, nil
}

// EnumName is the name of an enum value without the prefix, in lower case.
func EnumName(value fmt.Stringer, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(value.String(), prefix))
}
