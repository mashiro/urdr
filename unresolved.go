package urdr

import (
	"context"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
)

// maxUnresolved is how many requests unresolvedSends holds.
const maxUnresolved = 1000

// unresolvedSends holds the requests of a RemoteCommand's SendDelivery that
// may have been sent and whose outcome this process does not know. They are the
// only evidence of what was sent, so none makes room for another. One goes when
// its outcome is known or its reactor is done with the event.
//
// It does not outlive the process. A durable ledger of external sends would
// replace it.
type unresolvedSends struct {
	mu   sync.Mutex
	byID map[string]*unresolvedSend
}

type unresolvedSend struct {
	delivery EventDelivery
	request  proto.Message
	// asked is when the send began, or when expire last asked about it.
	asked time.Time
}

// keep returns the request that is held under the command ID, or holds the one
// that prepare returns. It refuses another one, before preparing it, when there
// is no room.
func (u *unresolvedSends) keep(id string, d EventDelivery, prepare func() (proto.Message, error)) (proto.Message, error) {
	if held, err := u.hold(id, nil); held != nil || err != nil {
		return held, err
	}
	request, err := prepare()
	if err != nil {
		return nil, err
	}
	return u.hold(id, &unresolvedSend{delivery: d, request: request, asked: time.Now()})
}

// hold returns the request under the command ID. Without one it holds that of
// s, if any, or tells that there is no room for it.
func (u *unresolvedSends) hold(id string, s *unresolvedSend) (proto.Message, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if first := u.byID[id]; first != nil {
		return first.request, nil
	}
	if len(u.byID) >= maxUnresolved {
		return nil, connect.Errorf(connect.CodeUnavailable, "the outcomes of %d earlier sends are unknown; this one was not sent", maxUnresolved)
	}
	if s == nil {
		return nil, nil
	}
	if u.byID == nil {
		u.byID = map[string]*unresolvedSend{}
	}
	u.byID[id] = s
	return s.request, nil
}

func (u *unresolvedSends) drop(id string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.byID, id)
}

// expire asks about a few of the sends whether their event is still to be
// delivered again, and forgets those for which it is not.
func (u *unresolvedSends) expire(ctx context.Context) {
	due := map[string]*unresolvedSend{}
	u.mu.Lock()
	for id, s := range u.byID {
		if len(due) == 4 {
			break
		}
		if time.Since(s.asked) >= time.Second {
			s.asked = time.Now()
			due[id] = s
		}
	}
	u.mu.Unlock()
	for id, s := range due {
		if passed, err := s.delivery.passed(ctx); err == nil && passed {
			u.drop(id)
		}
	}
}
