package emission

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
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
	case v.EmissionOperation_STAGE_UNSPECIFIED, v.EmissionOperation_STAGE_ACTIVATED, v.EmissionOperation_STAGE_ABORTED:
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
	case v.ViewSwitch_STAGE_UNSPECIFIED, v.ViewSwitch_STAGE_ACTIVATED, v.ViewSwitch_STAGE_ABORTED:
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
		if id := state.GetOperationId(); id != "" {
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
