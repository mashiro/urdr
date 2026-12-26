package urdr

import (
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/operator"
)

// These give package ops the operations of the exported types. The exported
// types have no methods for them, because an application does not call them
// while it handles commands and events.
type (
	appAccess          = operator.Access[operator.App]
	groupAccess        = operator.Access[operator.Group]
	remoteAccess       = operator.Access[operator.Remote]
	streamAccess       = operator.Access[operator.Stream[DeleteOption]]
	viewAccess[Tx any] = operator.ViewAccess[Tx]

	appOperator                                    struct{ *App }
	remoteOperator[C, R proto.Message]             struct{ *RemoteCommand[C, R] }
	streamOperator[S State[S, E], E proto.Message] struct{ *Stream[S, E] }
	viewOperator[Tx any]                           struct{ *TrackedView[Tx] }
)

func (r *reactor) operated() groupAccess { return func() operator.Group { return r } }
