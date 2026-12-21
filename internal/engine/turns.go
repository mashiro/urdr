package engine

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// turns gives the commands of this process on one stream their turns:
// one is decided and appended at a time, so a command does not decide on
// a state another command of the process is about to replace. It only
// saves lost races; the append's version check is what keeps a stream's
// commands, of this and other processes, consistent.
type turns struct {
	mu      sync.Mutex
	streams map[store.StreamRef]*turn
}

// turn is one stream's: held holds a value while a command has the turn,
// and users counts the commands that have or wait for it.
type turn struct {
	held  chan struct{}
	users int
}

// inTurn marks the context of a command that has its turns.
type inTurn struct{}

// take waits for the turns of the streams and returns the context to
// run the command in and what gives the turns back. A command sent
// while another has its turns in the same context, such as from a
// decide function, takes none: waiting for a stream its sender holds
// would never end. waited is how long the command waited, 0 when every
// turn was free.
func (t *turns) take(ctx context.Context, streams []store.StreamRef) (in context.Context, give func(), waited time.Duration, err error) {
	if ctx.Value(inTurn{}) != nil || len(streams) == 0 {
		return ctx, func() {}, 0, nil
	}
	// In one order, so two commands on the same two streams cannot each
	// wait for the other.
	if len(streams) > 1 {
		streams = slices.Clone(streams)
		slices.SortFunc(streams, func(a, b store.StreamRef) int {
			return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.ID, b.ID))
		})
	}
	taken := make([]*turn, 0, len(streams))
	give = func() {
		for i := len(taken) - 1; i >= 0; i-- {
			<-taken[i].held
			t.leave(streams[i], taken[i])
		}
	}
	for _, ref := range streams {
		s := t.enter(ref)
		select {
		case s.held <- struct{}{}:
			taken = append(taken, s)
			continue
		default:
		}
		start := time.Now()
		select {
		case s.held <- struct{}{}:
			taken = append(taken, s)
			waited += time.Since(start)
		case <-ctx.Done():
			t.leave(ref, s)
			give()
			return ctx, nil, 0, ctx.Err()
		}
	}
	return context.WithValue(ctx, inTurn{}, true), give, waited, nil
}

func (t *turns) enter(ref store.StreamRef) *turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.streams[ref]
	if s == nil {
		if t.streams == nil {
			t.streams = map[store.StreamRef]*turn{}
		}
		s = &turn{held: make(chan struct{}, 1)}
		t.streams[ref] = s
	}
	s.users++
	return s
}

func (t *turns) leave(ref store.StreamRef, s *turn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s.users--; s.users == 0 {
		delete(t.streams, ref)
	}
}

// TakeTurns serializes overlapping multi-stream decisions in this App.
// Storage still validates both heads against concurrent processes.
func (e *Engine) TakeTurns(ctx context.Context, refs []store.StreamRef) (context.Context, func(), error) {
	in, give, _, err := e.turns.take(ctx, refs)
	return in, give, err
}
