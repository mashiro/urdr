package engine

import (
	"sync"

	"github.com/mashiro/urdr/store"
)

// copies tells the runs of one request in this process, such as a call and its
// retry, that another one had its turn since they looked up the outcome. Runs
// of other requests on the same stream do not matter to them.
type copies struct {
	mu       sync.Mutex
	requests map[request]*Copies
}

// request is a command ID on its first stream.
type request struct {
	stream store.StreamRef
	id     string
}

// Copies is one request that a run of it has joined.
type Copies struct {
	all  *copies
	key  request
	runs int
	// turns counts the runs that ended a turn.
	turns uint64
}

// JoinCopies registers a run of the request. Join before the first lookup of
// its outcome, and Leave when the run ends.
func (e *Engine) JoinCopies(stream store.StreamRef, id string) *Copies {
	all, key := &e.copies, request{stream, id}
	all.mu.Lock()
	defer all.mu.Unlock()
	c := all.requests[key]
	if c == nil {
		if all.requests == nil {
			all.requests = map[request]*Copies{}
		}
		c = &Copies{all: all, key: key}
		all.requests[key] = c
	}
	c.runs++
	return c
}

// Turns returns how many runs of the request have ended a turn. A lookup that
// began with the same count has seen what they left.
func (c *Copies) Turns() uint64 {
	c.all.mu.Lock()
	defer c.all.mu.Unlock()
	return c.turns
}

// EndTurn says that a run may have decided the request. Call it before the
// turn is given back.
func (c *Copies) EndTurn() {
	c.all.mu.Lock()
	defer c.all.mu.Unlock()
	c.turns++
}

// Leave ends the run.
func (c *Copies) Leave() {
	c.all.mu.Lock()
	defer c.all.mu.Unlock()
	if c.runs--; c.runs == 0 {
		delete(c.all.requests, c.key)
	}
}
