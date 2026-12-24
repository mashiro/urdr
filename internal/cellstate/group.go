package cellstate

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// Contract identifies a fixed group and the processing IDs it exclusively owns.
// An empty ID identifies a subscriber using the mutable handler version protocol.
type Contract struct {
	ID         string
	Processors []string
}

// Registration validates a group's first registration and every restart.
// Worker count, retry delays and the initial start choice do not change identity.
func Registration(r *v.StartSubscriberRequest) (Contract, error) {
	g := r.GetContract()
	if g == nil {
		return Contract{}, nil
	}
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid group contract")
	if r.HasFromSubscriber() || r.GetHandlerVersion() != 0 || len(g.GetHandlers()) == 0 || len(g.GetHandlers()) > 256 {
		return Contract{}, invalid
	}
	if g.GetBatch() && (!g.GetView() || len(g.GetHandlers()) != 1) {
		return Contract{}, invalid
	}
	var c Contract
	seen := map[string]bool{}
	for _, h := range g.GetHandlers() {
		if !cellatomic.ValidName(h.GetStreamType()) || !cellatomic.ValidName(h.GetEventUnion()) || len(h.GetCases()) == 0 {
			return Contract{}, invalid
		}
		for _, name := range h.GetCases() {
			if !cellatomic.ValidName(name) {
				return Contract{}, invalid
			}
		}
		id := h.GetProcessingId()
		if g.GetView() {
			if id != "" || seen[h.GetStreamType()] {
				return Contract{}, invalid
			}
			seen[h.GetStreamType()] = true
		} else {
			if !cellatomic.ValidName(id) || seen[id] {
				return Contract{}, invalid
			}
			seen[id] = true
			c.Processors = append(c.Processors, id)
		}
	}
	slices.Sort(c.Processors)
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(g)
	if err != nil {
		return Contract{}, invalid
	}
	sum := sha256.Sum256(b)
	c.ID = hex.EncodeToString(sum[:])
	return c, nil
}

// ContractMismatch rejects a change before a worker can take over progress.
func ContractMismatch(name string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has a different group contract", name)
}

// AlreadyOwned rejects moving an Action by registering it under a new name.
func AlreadyOwned(id string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "processing ID %q belongs to another group", id)
}

// ProtectedGroup rejects administrative changes that bypass the contract.
func ProtectedGroup() error {
	return connect.NewError(connect.CodeFailedPrecondition, "a fixed group does not support skipping or changing handler versions")
}
