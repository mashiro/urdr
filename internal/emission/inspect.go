package emission

import (
	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Inspect checks that the records of the active contract and of the running
// operation can be read and that the control record of every shard has their
// version. It fails with DataLoss.
func Inspect(get Get, controls ...uint64) error {
	state, _, err := current(get)
	if err != nil {
		return err
	}
	for j, version := range controls {
		if version != state.GetVersion() {
			return connect.Errorf(connect.CodeDataLoss, "the control record of shard %d has version %d of the emission contract, not %d", j, version, state.GetVersion())
		}
	}
	if _, err := new(Definitions).Version(state.GetVersion(), get); err != nil {
		return err
	}
	id := state.GetOperationId()
	if id == "" {
		return nil
	}
	change := new(v.ViewSwitch)
	if found, err := load(get, switchKey+id, change); err != nil || found {
		if err == nil && change.GetNumber() != state.GetOperationNumber() {
			err = damaged(switchKey + id)
		}
		return err
	}
	erasure := new(v.StreamErasure)
	if found, err := load(get, erasureKey+id, erasure); err != nil || found {
		if err == nil && erasure.GetNumber() != state.GetOperationNumber() {
			err = damaged(erasureKey + id)
		}
		return err
	}
	op := new(v.EmissionOperation)
	if found, err := load(get, operationKey+id, op); err != nil || !found || op.GetNumber() != state.GetOperationNumber() {
		return cmpErr(err, damaged(operationKey+id))
	}
	_, err = readContract(get, op.GetContractId())
	return err
}
