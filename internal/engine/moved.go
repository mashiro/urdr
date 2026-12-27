package engine

import (
	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Moved is where a scheduled command is decided instead.
type Moved struct {
	Targets   []store.StreamRef
	CommandID string
}

// Marshal returns the outcome that stands for the move. Its code is never one
// of a recorded rejection (IsDecision).
func (m Moved) Marshal() ([]byte, error) {
	to := v.MovedCommand_builder{CommandId: m.CommandID}
	for _, ref := range m.Targets {
		to.Targets = append(to.Targets, v.StreamName_builder{Type: ref.Type, Id: ref.ID}.Build())
	}
	detail, err := connectproto.NewErrorDetail(to.Build())
	if err != nil {
		return nil, err
	}
	return MarshalRejection(connect.NewError(connect.CodeAborted, "the command moved to other streams").WithDetail(detail))
}

// MovedTo returns where the command of an outcome moved, or nil when the
// outcome is its decision.
func MovedTo(rejection []byte) (*Moved, error) {
	if len(rejection) == 0 {
		return nil, nil
	}
	err, invalid := UnmarshalRejection(rejection)
	if invalid != nil {
		return nil, invalid
	}
	if err.Code() != connect.CodeAborted {
		return nil, nil
	}
	for _, d := range err.Details() {
		to := new(v.MovedCommand)
		if d.Type != string(to.ProtoReflect().Descriptor().FullName()) {
			continue
		}
		if err := proto.Unmarshal(d.Value, to); err != nil {
			return nil, err
		}
		if len(to.GetTargets()) > 0 && to.GetCommandId() != "" {
			m := &Moved{CommandID: to.GetCommandId()}
			for _, t := range to.GetTargets() {
				m.Targets = append(m.Targets, store.StreamRef{Type: t.GetType(), ID: t.GetId()})
			}
			return m, nil
		}
	}
	return nil, connect.NewError(connect.CodeDataLoss, "an outcome says neither how nor where the command was decided")
}
