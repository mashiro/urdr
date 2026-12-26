package engine

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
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
	// rivals has the values that another process was faster on, and until when
	// that counts.
	rivals map[store.StreamRef]*rival
}

type rival struct {
	until time.Time
	pause time.Duration
	given int
}

// turn is one stream's: held holds a value while a command has the turn,
// and users counts the commands that have it or wait for it now.
//
// The turn of a value also lets commands through that only change its rows,
// between two that decide on them: waiting is how many of them wait until ended is
// closed, and changing is how many have gone on since then. idle is closed when
// there are none left.
type turn struct {
	held              chan struct{}
	users             int
	waiting, changing int
	ended, idle       chan struct{}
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
		s = &turn{held: make(chan struct{}, 1), ended: make(chan struct{})}
		t.streams[ref] = s
	}
	s.users++
	return s
}

func (t *turns) leave(ref store.StreamRef, s *turn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s.users--; s.users == 0 {
		s.letChange() // Nobody is left to do it.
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
	if outside.Value(inTurn{}) != nil {
		return func() {}, nil
	}
	_, give, _, err = e.turns.take(outside, values)
	if errors.Is(err, errQueueFull) {
		err = overloaded("the rows that it decides on")
	}
	if err != nil {
		return nil, err
	}
	e.turns.awaitChanges(outside, values)
	end := give
	return e.turns.pausing(values, func() {
		e.turns.letChange(values)
		end()
	}), nil
}

// letChange lets the commands go on that wait to change the rows.
func (t *turns) letChange(values []store.StreamRef) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ref := range values {
		t.streams[ref].letChange()
	}
}

func (s *turn) letChange() {
	if s.waiting == 0 {
		return
	}
	if s.changing == 0 {
		s.idle = make(chan struct{})
	}
	s.changing, s.waiting = s.changing+s.waiting, 0
	close(s.ended)
	s.ended = make(chan struct{})
}

// awaitChanges waits for the ones that letChange has let go on, but not longer
// than they would wait themselves.
func (t *turns) awaitChanges(ctx context.Context, values []store.StreamRef) {
	var all []chan struct{}
	t.mu.Lock()
	for _, ref := range values {
		if s := t.streams[ref]; s.changing > 0 {
			all = append(all, s.idle)
		}
	}
	t.mu.Unlock()
	awaitAll(ctx, all, PassTime)
}

// awaitAll returns early after the limit, or when ctx ends.
func awaitAll(ctx context.Context, all []chan struct{}, limit time.Duration) {
	if len(all) == 0 {
		return
	}
	over := time.NewTimer(limit)
	defer over.Stop()
	for _, one := range all {
		select {
		case <-one:
		case <-over.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

const (
	// rivalTime is how long a process makes room for another one after it has lost
	// against it, once in rivalTurns turns.
	rivalTime  = 10 * time.Second
	rivalTurns = 8
	// maxPause limits the room for one attempt.
	maxPause = 20 * time.Millisecond
)

// RowsLost says that a command with the turns of the values has lost against
// another process, in an attempt that took so long. For a while this process then
// leaves the time for such an attempt after some of its commands on the values.
// Without it, a process whose commands follow each other closely leaves no time at
// all for the ones of another process, which need a moment without a change.
func (e *Engine) RowsLost(values []store.StreamRef, took time.Duration) {
	t, now := &e.turns, time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	for ref, r := range t.rivals {
		if now.After(r.until) {
			delete(t.rivals, ref)
		}
	}
	if t.rivals == nil {
		t.rivals = map[store.StreamRef]*rival{}
	}
	for _, ref := range values {
		if t.rivals[ref] == nil {
			t.rivals[ref] = new(rival)
		}
		t.rivals[ref].until, t.rivals[ref].pause = now.Add(rivalTime), min(took, maxPause)
	}
}

// pausing gives the turns back after a pause for other processes. The command
// does not wait for it.
func (t *turns) pausing(values []store.StreamRef, give func()) func() {
	return func() {
		var pause time.Duration
		t.mu.Lock()
		for _, ref := range values {
			if r := t.rivals[ref]; r != nil && time.Now().Before(r.until) {
				if r.given++; r.given%rivalTurns == 0 {
					pause = max(pause, r.pause)
				}
			}
		}
		t.mu.Unlock()
		if pause == 0 {
			give()
			return
		}
		// Two processes that lose at once must not pause in step.
		time.AfterFunc(pause+rand.N(pause), give)
	}
}

// RowsWanted tells whether a command has or waits for the turn of one of the
// values.
func (e *Engine) RowsWanted(outside context.Context, values []store.StreamRef) bool {
	if len(values) == 0 || outside.Value(inTurn{}) != nil {
		return false
	}
	e.turns.mu.Lock()
	defer e.turns.mu.Unlock()
	return slices.ContainsFunc(values, func(ref store.StreamRef) bool { return e.turns.streams[ref] != nil })
}

// PassTime limits how long a command waits in all with LetRowsPass.
const PassTime = 100 * time.Millisecond

// LetRowsPass is for a command that changes rows under values without a decision
// on them. It waits until the command has gone that has the turn of them now, and
// would have to decide again. The next one waits until done is called. The caller
// gets in no line, so that such commands never wait for each other. It is a
// courtesy: the command goes on after the limit, because the other one may wait
// for something else. waited is how long it took.
func (e *Engine) LetRowsPass(outside context.Context, values []store.StreamRef, limit time.Duration) (waited time.Duration, done func()) {
	if len(values) == 0 || limit <= 0 || outside.Value(inTurn{}) != nil {
		return 0, func() {}
	}
	t := &e.turns
	var in []*turn
	var ended []chan struct{}
	t.mu.Lock()
	for _, ref := range values {
		if s := t.streams[ref]; s != nil {
			s.waiting++
			in, ended = append(in, s), append(ended, s.ended)
		}
	}
	t.mu.Unlock()
	if len(in) == 0 {
		return 0, func() {}
	}
	start := time.Now()
	awaitAll(outside, ended, limit)
	t.mu.Lock()
	defer t.mu.Unlock()
	var through []*turn
	for i, s := range in {
		select {
		case <-ended[i]:
			through = append(through, s)
		default:
			s.waiting--
		}
	}
	return time.Since(start), func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		for _, s := range through {
			if s.changing--; s.changing == 0 {
				close(s.idle)
			}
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
		err = overloaded("the stream")
	}
	return in, give, waited, err
}
