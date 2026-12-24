package emission

import (
	"context"
	"slices"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// ChangeKind tells whether an operation also hands groups over.
func ChangeKind(op *v.EmissionOperation) v.RunningOperation_Kind {
	if len(op.GetGroups()) > 0 {
		return v.RunningOperation_KIND_GROUP_HANDOVER
	}
	return v.RunningOperation_KIND_EMISSION_CHANGE
}

// ChangeStage is how far an operation has got, as an operator sees it.
func ChangeStage(op *v.EmissionOperation) v.RunningOperation_Stage {
	switch op.GetStage() {
	case v.EmissionOperation_STAGE_CLOSING:
		return v.RunningOperation_STAGE_CLOSING
	case v.EmissionOperation_STAGE_CLOSED:
		return v.RunningOperation_STAGE_CUT
	case v.EmissionOperation_STAGE_FREEZING:
		return v.RunningOperation_STAGE_FREEZING
	case v.EmissionOperation_STAGE_FROZEN:
		if op.GetMoved() {
			return v.RunningOperation_STAGE_MOVED
		}
		return v.RunningOperation_STAGE_FROZEN
	case v.EmissionOperation_STAGE_ACTIVATED:
		return v.RunningOperation_STAGE_ACTIVATED
	case v.EmissionOperation_STAGE_ABORTED:
		return v.RunningOperation_STAGE_ABORTED
	case v.EmissionOperation_STAGE_UNSPECIFIED:
	}
	return v.RunningOperation_STAGE_UNSPECIFIED
}

// SwitchStage is how far a switch has got, as an operator sees it.
func SwitchStage(op *v.ViewSwitch) v.RunningOperation_Stage {
	switch op.GetStage() {
	case v.ViewSwitch_STAGE_CLOSING:
		return v.RunningOperation_STAGE_CLOSING
	case v.ViewSwitch_STAGE_CUT:
		return v.RunningOperation_STAGE_CUT
	case v.ViewSwitch_STAGE_PREPARED:
		return v.RunningOperation_STAGE_PREPARED
	case v.ViewSwitch_STAGE_ACTIVATED:
		return v.RunningOperation_STAGE_ACTIVATED
	case v.ViewSwitch_STAGE_ABORTED:
		return v.RunningOperation_STAGE_ABORTED
	case v.ViewSwitch_STAGE_UNSPECIFIED:
	}
	return v.RunningOperation_STAGE_UNSPECIFIED
}

// ErasureStage is how far an erasure has got, as an operator sees it.
func ErasureStage(op *v.StreamErasure) v.RunningOperation_Stage {
	switch op.GetStage() {
	case v.StreamErasure_STAGE_PREPARING:
		return v.RunningOperation_STAGE_PREPARING
	case v.StreamErasure_STAGE_ABORTING:
		return v.RunningOperation_STAGE_ABORTING
	case v.StreamErasure_STAGE_ABORTED:
		return v.RunningOperation_STAGE_ABORTED
	case v.StreamErasure_STAGE_DECIDED:
		return v.RunningOperation_STAGE_DECIDED
	case v.StreamErasure_STAGE_ERASED:
		return v.RunningOperation_STAGE_ERASED
	case v.StreamErasure_STAGE_UNSPECIFIED:
	}
	return v.RunningOperation_STAGE_UNSPECIFIED
}

// ChangedGroups names the groups of a handover: each one that changes, and then
// those that split off it.
func ChangedGroups(op *v.EmissionOperation) []string {
	var out []string
	for _, g := range op.GetGroups() {
		out = append(out, g.GetChange().GetSubscriber())
		for _, n := range g.GetChange().GetSplit() {
			out = append(out, n.GetSubscriber())
		}
	}
	return out
}

// recordChange adds to the history that an operation reached another stage than
// before. The transaction that stores the stage calls it, so a repeated request
// adds nothing.
func recordChange(tx Tx, op *v.EmissionOperation, before v.RunningOperation_Stage, actor string) error {
	kind, targets := cellstate.RequestEmissionChange, []string{""}
	if ChangeKind(op) == v.RunningOperation_KIND_GROUP_HANDOVER {
		kind, targets = cellstate.RequestGroupHandover, ChangedGroups(op)
	}
	return record(tx, kind, op.GetId(), before, ChangeStage(op), actor, targets...)
}

// recordSwitch is recordChange for a switch.
func recordSwitch(tx Tx, op *v.ViewSwitch, before v.RunningOperation_Stage, actor string) error {
	return record(tx, cellstate.RequestViewSwitch, op.GetId(), before, SwitchStage(op), actor, op.GetView())
}

// Escape only the type so that the first dash always separates it from the ID.
var erasureType = strings.NewReplacer("%", "%25", "-", "%2D")

// recordErasure is recordChange for an erasure.
func recordErasure(tx Tx, op *v.StreamErasure, before v.RunningOperation_Stage, actor string) error {
	name := erasureType.Replace(op.GetStreamType()) + "-" + op.GetStreamId()
	return record(tx, cellstate.RequestStreamErasure, op.GetOperationId(), before, ErasureStage(op), actor, name)
}

func record(tx Tx, kind cellstate.RequestKind, operation string, before, now v.RunningOperation_Stage, actor string, targets ...string) error {
	if before == now {
		return nil
	}
	latest, err := tx.State(0, cellstate.LatestStage(operation), "", 1)
	if err != nil {
		return err
	}
	changes, err := cellstate.StageAudits(latest, cellstate.Request{Kind: kind, Operation: operation, Stage: StageName(now), Actor: actor}, targets...)
	if err != nil {
		return err
	}
	return tx.Change(0, changes...)
}

// StageName is the name of a stage in the history.
func StageName(s v.RunningOperation_Stage) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "STAGE_"))
}

// NamedStage is the stage with the name, or unspecified.
func NamedStage(name string) v.RunningOperation_Stage {
	return v.RunningOperation_Stage(v.RunningOperation_Stage_value["STAGE_"+strings.ToUpper(name)])
}

// ReadOperations returns the operations that began and have not ended.
func (s *Service) ReadOperations(ctx context.Context, _ *v.ReadOperationsRequest) (*v.ReadOperationsResponse, error) {
	var out *v.ReadOperationsResponse
	err := s.store.Read(ctx, func(get Get) error {
		out = new(v.ReadOperationsResponse)
		// The contract itself is not needed, so a damaged one hides nothing here.
		state := new(v.EmissionState)
		if _, err := load(get, stateKey, state); err != nil {
			return err
		}
		erasures, err := runningErasures(get)
		if err != nil {
			return err
		}
		out.SetErasures(erasures)
		// An erasure that holds back events is in the list already.
		if id := state.GetOperationId(); id != "" && !slices.ContainsFunc(erasures, func(op *v.StreamErasure) bool { return op.GetOperationId() == id }) {
			change, view := new(v.EmissionOperation), new(v.ViewSwitch)
			if found, err := load(get, operationKey+id, change); err != nil {
				return err
			} else if found {
				out.SetChange(change)
			} else if found, err := load(get, switchKey+id, view); err != nil || !found {
				return cmpErr(err, damaged(operationKey+id))
			} else {
				out.SetViewSwitch(view)
			}
		}
		list := new(v.OmissionList)
		if _, err := load(get, reservedKey, list); err != nil {
			return err
		}
		var omissions []*v.ViewOmission
		for _, id := range list.GetOperationIds() {
			o := new(v.ViewOmission)
			if found, err := load(get, omissionKey+id, o); err != nil || !found {
				return cmpErr(err, damaged(omissionKey+id))
			}
			omissions = append(omissions, o)
		}
		out.SetOmissions(omissions)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
