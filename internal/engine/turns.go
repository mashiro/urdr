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
	// limit is how many commands may wait for one stream, besides the one that
	// has its turn. Zero has no limit.
	limit int

	mu      sync.Mutex
	streams map[store.StreamRef]*turn
}

// turn is one stream's: held holds a value while a command has the turn,
// and users counts the commands that have it or wait for it now.
type turn struct {
	held  chan struct{}
	users int
}

var errQueueFull = errors.New("too many commands wait for the stream")

// inTurn marks the context of a command that has its turns.
type inTurn struct{}

// take waits for the turns of the streams and returns the context to
// run the command in and what gives the turns back. Commands get the turn of a
// stream in the order in which they began to wait for it.
//
// A command on two streams takes their turns one after the other and has a
// place only in the queue of the stream that it waits for now, so that a busy
// stream does not fill the queue of an idle one. It is refused at once when
// either queue is full, and later when the second queue filled up while it
// waited for the first. It then gives back what it has.
//
// A command sent while another has its turns in the same context, such as from
// a decide function, takes none: waiting for a stream its sender holds would
// never end. waited is how long the command waited, also in vain, and 0 when
// every turn was free.
func (t *turns) take(ctx context.Context, streams []store.StreamRef) (in context.Context, give func(), waited time.Duration, err error) {
	if ctx.Value(inTurn{}) != nil || len(streams) == 0 {
		return ctx, func() {}, 0, nil
	}
	if t.full(ctx, streams) {
		return ctx, nil, 0, errQueueFull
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
		for i, s := range taken {
			<-s.held
			t.leave(streams[i], s)
		}
	}
	for _, ref := range streams {
		s, wait, err := t.await(ctx, ref)
		waited += wait
		if err != nil {
			give()
			return ctx, nil, waited, err
		}
		taken = append(taken, s)
	}
	return context.WithValue(ctx, inTurn{}, true), give, waited, nil
}

// await waits for the turn of one stream.
func (t *turns) await(ctx context.Context, ref store.StreamRef) (s *turn, waited time.Duration, err error) {
	if s = t.enter(ref); s == nil {
		return nil, 0, errQueueFull
	}
	select {
	case s.held <- struct{}{}:
		return s, 0, nil
	default:
	}
	start := time.Now()
	select {
	case s.held <- struct{}{}:
		return s, time.Since(start), nil
	case <-ctx.Done():
		t.leave(ref, s)
		return nil, time.Since(start), ctx.Err()
	}
}

// full reports whether a command would be refused now. It takes no place.
func (t *turns) full(ctx context.Context, streams []store.StreamRef) bool {
	if t.limit == 0 || ctx.Value(inTurn{}) != nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.ContainsFunc(streams, func(ref store.StreamRef) bool { return t.streams[ref].full(t.limit) })
}

// full reports whether limit commands wait behind the one that has the turn.
func (s *turn) full(limit int) bool { return s != nil && limit > 0 && s.users > limit }

// enter takes a place in the queue of the stream, or returns nil.
func (t *turns) enter(ref store.StreamRef) *turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.streams[ref]
	if s.full(t.limit) {
		return nil
	}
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

// QueueFull returns the error of TakeTurns when it would refuse the command
// now. Ask before work that is only worth doing for a command that can run.
func (e *Engine) QueueFull(ctx context.Context, refs []store.StreamRef) error {
	if e.turns.full(ctx, refs) {
		return overloaded("the stream")
	}
	return nil
}

func overloaded(what string) error {
	return cellatomic.WithReason(connect.NewError(connect.CodeResourceExhausted, "too many commands wait for "+what+"; try again later"), cellatomic.OverloadedReason)
}

// TakeRowTurns takes turns on values of lists that commands decide on, for a
// command that has the turns of its streams already. No command waits for a
// stream while it has the turn of a value. outside is the context from before
// TakeTurns: a command that another one sends takes none here either.
func (e *Engine) TakeRowTurns(outside context.Context, values []store.StreamRef) (give func(), err error) {
	_, give, _, err = e.turns.take(outside, values)
	if errors.Is(err, errQueueFull) {
		err = overloaded("the rows that it decides on")
	}
	return give, err
}

// TakeTurns waits until the App runs no other command on the streams. The
// Cell still validates the heads against other processes. waited is how long
// it took. A stream with a full queue is ResourceExhausted, which is not
// recorded.
func (e *Engine) TakeTurns(ctx context.Context, refs []store.StreamRef) (in context.Context, give func(), waited time.Duration, err error) {
	in, give, waited, err = e.turns.take(ctx, refs)
	if errors.Is(err, errQueueFull) {
		err = overloaded("the stream")
	}
	return in, give, waited, err
}
