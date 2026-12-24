package emission

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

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
