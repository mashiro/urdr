package urdr

import "github.com/mashiro/urdr/internal/operator"

// These give package ops the operations of the exported types. The exported
// types have no methods for them, because an application does not call them
// while it handles commands and events.
type (
	appAccess          = operator.Access[operator.App]
	groupAccess        = operator.Access[operator.Group]
	viewAccess[Tx any] = operator.ViewAccess[Tx]

	appOperator          struct{ *App }
	viewOperator[Tx any] struct{ *TrackedView[Tx] }
)

func (r *reactor) operated() groupAccess { return func() operator.Group { return r } }
