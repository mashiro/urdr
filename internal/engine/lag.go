package engine

import (
	"context"
	"slices"
)

// lag finds the shards a follower, a reactor or a background projection, is
// behind on. It reads the follower's positions when the follower takes its
// shards, and after that compares the heads the process knows with the head
// each shard had when the follower was last found to have nothing left on
// it. It reads the positions again when the heads may be behind: after a
// notice found no heads seen, while the process is not listening, and after
// a failure was forgotten, a reactor paused or resumed, an event skipped or
// a projection reset. A pause is why a reactor must: one that falls between
// the two reads of a round leaves the round without events and without an
// error, and the shard would count as caught up at a head whose events the
// reactor never read.
type lag struct {
	e      *Engine
	name   string
	shards []int16
	// caughtUp is the head each shard had when the follower was last found
	// to have nothing left on it, and at the heads behind last took.
	caughtUp, at map[int16]uint64
	// read tells that the positions were read; unread and resumes, how many
	// notices had found no heads seen then and what resumeGen was.
	read            bool
	unread, resumes uint64
	// fast tells that behind last compared the heads, and read no positions.
	fast bool
	// positions are the follower's positions on the shards it had nothing
	// left on when behind last read them, and nil when it read none or the
	// follower was paused.
	positions map[int16]uint64
}

func newLag(e *Engine, name string, shards []int16) *lag {
	return &lag{e: e, name: name, shards: shards, caughtUp: map[int16]uint64{}}
}

// behind returns the shards the follower may be behind on. resumeGen is the
// generation of the engine's resumed signal, taken before the call.
func (l *lag) behind(ctx context.Context, resumeGen uint64) ([]int16, error) {
	// The heads are taken before anything is read: a round reads at least
	// the events they tell of.
	at, failed := l.e.heads.at(l.shards)
	l.at = at
	l.fast = l.read && failed == l.unread && resumeGen == l.resumes && l.e.listening.Load()
	l.positions = nil
	if l.fast {
		return l.localBehind(), nil
	}
	// The positions say where the follower is; the heads the process knows
	// may be behind what other processes appended.
	behind, caught, err := l.e.progress.behind(ctx, l.name, l.shards, l.e.Store.FollowerPositions)
	if err != nil {
		return nil, err
	}
	l.positions = caught
	for _, sh := range l.shards {
		if !slices.Contains(behind, sh) {
			l.caught(sh)
		}
	}
	l.read, l.unread, l.resumes = true, failed, resumeGen
	return behind, nil
}

// caught records that a round since behind left the follower nothing on the
// shard.
func (l *lag) caught(shard int16) {
	l.caughtUp[shard] = max(l.caughtUp[shard], l.at[shard])
}

// refresh takes a newer snapshot of the local heads for a queued group.
// Heads only grow, so this keeps every shard the group already submitted.
func (l *lag) refresh() []int16 {
	l.at, _ = l.e.heads.at(l.shards)
	return l.localBehind()
}

func (l *lag) localBehind() []int16 {
	var behind []int16
	for _, sh := range l.shards {
		if l.at[sh] > l.caughtUp[sh] {
			behind = append(behind, sh)
		}
	}
	return behind
}
