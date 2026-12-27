package urdr

import (
	"sync"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellstate"
)

type deliveryGrantKey struct{}

// deliveryGrant is the current grant of the delivery that a handler runs in.
// The Cell checks it with what the handler records.
type deliveryGrant struct {
	owner             *reactor
	cell              Cell
	subscriber, epoch string
	id                func() string
	steps             sync.Map // step key to position, for cleanup after an Ack
}

// Each invocation must finish its own steps before it acknowledges the
// event. Even an accidental nil return cannot discard a failed one.
type actionSends struct {
	grant   *deliveryGrant
	mu      sync.Mutex
	closed  bool
	pending map[string]error
}

func (s *actionSends) begin(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return connect.NewError(connect.CodeFailedPrecondition, "the Action already returned")
	}
	if err, ok := s.pending[key]; ok && err == nil {
		return connect.NewError(connect.CodeAborted, "this effect is already running")
	}
	if s.pending == nil {
		s.pending = make(map[string]error)
	}
	s.pending[key] = nil
	return nil
}

func (s *actionSends) finish(key string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		delete(s.pending, key)
	} else {
		s.pending[key] = err
	}
}

func (s *actionSends) close(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if err != nil {
		return err
	}
	for _, problem := range s.pending {
		if problem != nil {
			return problem
		}
		return connect.NewError(connect.CodeAborted, "the Action returned during a step")
	}
	return nil
}

// unreadStep reports whether a step failed because another release recorded it
// with another type, and the handler has not read it otherwise.
func (s *actionSends) unreadStep() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, err := range s.pending {
		if cellstate.IsStepType(err) {
			return true
		}
	}
	return false
}
