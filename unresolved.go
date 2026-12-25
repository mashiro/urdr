package urdr

import (
	"context"
	"slices"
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
	id       string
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
	return u.hold(id, &unresolvedSend{id: id, delivery: d, request: request, asked: time.Now()})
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

// expire asks about the sends that it asked about longest ago whether their
// event is still to be delivered again, and forgets those for which it is not.
// Without room for another send it asks about more of them, until there is.
func (u *unresolvedSends) expire(ctx context.Context) {
	due, full := u.due()
	if !full {
		for _, s := range due {
			u.ask(ctx, s)
		}
		return
	}
	var wg sync.WaitGroup
	next := make(chan *unresolvedSend)
	for range 8 {
		wg.Go(func() {
			for s := range next {
				u.ask(ctx, s)
			}
		})
	}
	for _, s := range due {
		if ctx.Err() != nil || !u.full() {
			break
		}
		next <- s
	}
	close(next)
	wg.Wait()
}

// due takes the next sends to ask about, and tells whether there is no room.
func (u *unresolvedSends) due() (due []*unresolvedSend, full bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	full = len(u.byID) >= maxUnresolved
	some := 4
	if full {
		some = 64
	}
	now := time.Now()
	for _, s := range u.byID {
		if now.Sub(s.asked) >= time.Second {
			due = append(due, s)
		}
	}
	slices.SortFunc(due, func(a, b *unresolvedSend) int { return a.asked.Compare(b.asked) })
	due = due[:min(some, len(due))]
	for _, s := range due {
		s.asked = now
	}
	return due, full
}

func (u *unresolvedSends) full() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.byID) >= maxUnresolved
}

func (u *unresolvedSends) ask(ctx context.Context, s *unresolvedSend) {
	if passed, err := s.delivery.passed(ctx); err == nil && passed {
		u.drop(s.id)
	}
}
