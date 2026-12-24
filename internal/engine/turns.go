package engine

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// turns gives the commands of this process on one stream their turns:
// one is decided and appended at a time, so a command does not decide on
// a state another command of the process is about to replace. It only
// saves lost races; the append's version check is what keeps a stream's
// commands, of this and other processes, consistent.
type turns struct {
	// limit is how many commands may wait for one stream. Zero has no limit.
	limit int

	mu      sync.Mutex
	streams map[store.StreamRef]*turn
}

// turn is one stream's: held holds a value while a command has the turn,
// and users counts the commands that have or wait for it.
type turn struct {
	held  chan struct{}
	users int
}

var errQueueFull = errors.New("too many commands wait for the stream")

// inTurn marks the context of a command that has its turns.
type inTurn struct{}

// take waits for the turns of the streams and returns the context to
// run the command in and what gives the turns back. Commands get their turns
// in the order they came. A command that finds too many others waiting for any
// of its streams is refused at once, before it takes a place. A command sent
// while another has its turns in the same context, such as from a
// decide function, takes none: waiting for a stream its sender holds
// would never end. waited is how long the command waited, also in vain, and 0
// when every turn was free.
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
	places, err := t.enter(streams)
	if err != nil {
		return ctx, nil, 0, err
	}
	taken := 0
	give = func() {
		for _, s := range places[:taken] {
			<-s.held
		}
		t.leave(streams, places)
	}
	for _, s := range places {
		select {
		case s.held <- struct{}{}:
			taken++
			continue
		default:
		}
		start := time.Now()
		select {
		case s.held <- struct{}{}:
			taken++
			waited += time.Since(start)
		case <-ctx.Done():
			give()
			return ctx, nil, waited + time.Since(start), ctx.Err()
		}
	}
	return context.WithValue(ctx, inTurn{}, true), give, waited, nil
}

// enter takes a place in the queues of all streams, or of none.
func (t *turns) enter(streams []store.StreamRef) ([]*turn, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.limit > 0 {
		for _, ref := range streams {
			if s := t.streams[ref]; s != nil && s.users > t.limit {
				return nil, errQueueFull
			}
		}
	}
	if t.streams == nil {
		t.streams = map[store.StreamRef]*turn{}
	}
	places := make([]*turn, len(streams))
	for i, ref := range streams {
		s := t.streams[ref]
		if s == nil {
			s = &turn{held: make(chan struct{}, 1)}
			t.streams[ref] = s
		}
		s.users++
		places[i] = s
	}
	return places, nil
}

func (t *turns) leave(streams []store.StreamRef, places []*turn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, s := range places {
		if s.users--; s.users == 0 {
			delete(t.streams, streams[i])
		}
	}
}

// TakeTurns waits until the App runs no other command on the streams. The
// Cell still validates the heads against other processes. waited is how long
// it took. A stream with a full queue is ResourceExhausted, which is not
// recorded.
func (e *Engine) TakeTurns(ctx context.Context, refs []store.StreamRef) (in context.Context, give func(), waited time.Duration, err error) {
	in, give, waited, err = e.turns.take(ctx, refs)
	if errors.Is(err, errQueueFull) {
		err = cellatomic.WithReason(connect.NewError(connect.CodeResourceExhausted, "too many commands wait for the stream; try again later"), cellatomic.OverloadedReason)
	}
	return in, give, waited, err
}
