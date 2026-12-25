package foundationdb

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// queuePoll is a hint for the first page of a worker scan only. A watch
// is relative to the transaction that read the queue. Any completion,
// including a watch error, forces another read.
type queuePoll struct {
	mu    sync.Mutex
	watch fdb.FutureNil
	until time.Time
	owner string
}

// dueQueue is the state prefix of the timers of this epoch in order of their
// next attempt.
func (g *gateway) dueQueue() string { return cellstate.DueQueue(g.log.Epoch()) }

// The due indexes of all epochs share one wake key.
const dueWake = "due/"

type queueKey struct {
	shard  int
	prefix string
	// group is the one of the poller.
	group string
}

func (q *queuePoll) cancel() {
	if q.watch != nil {
		q.watch.Cancel()
		q.watch = nil
	}
}

// Close releases the watches owned by this gateway, not the shared database.
func (g *gateway) Close() error {
	g.polls.Range(func(_, value any) bool {
		q := value.(*queuePoll)
		q.mu.Lock()
		q.cancel()
		q.mu.Unlock()
		return true
	})
	return nil
}

// A poll lease suppresses competing scans of a busy shard by workers of one
// group. Another group can have work that this one leaves alone. It does not
// authorize a timer to fire. The timer's own version and claim do that.
const pollLease = 3 * time.Second

type pollResult struct {
	page  *v.ScanStateResponse
	watch fdb.FutureNil
	until time.Time
	owner string
}

func (g *gateway) pollTimers(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j := int(r.GetShard())
	key := queueKey{j, dueWake, r.GetPollerGroup()}
	slot, ok := g.polls.Load(key)
	if !ok {
		slot, _ = g.polls.LoadOrStore(key, &queuePoll{})
	}
	q := slot.(*queuePoll)
	q.mu.Lock()
	defer q.mu.Unlock()
	now := g.clockNow()
	if q.watch != nil {
		if !q.watch.IsReady() && (q.until.IsZero() || now.Before(q.until)) {
			return &v.ScanStateResponse{}, nil
		}
		q.cancel()
	} else if q.owner != "" && q.owner != r.GetPoller() && now.Before(q.until) {
		return &v.ScanStateResponse{}, nil
	}
	result, err := mutate(ctx, g, func(tx fdb.Transaction) (*pollResult, error) {
		now := g.clockNow()
		var until time.Time
		// A standby checks the lease before touching the due index.
		k := g.key(j, "timer-poller", r.GetPollerGroup())
		data := tx.Get(k).MustGet()
		if len(data) >= 8 {
			until = time.UnixMicro(int64(binary.BigEndian.Uint64(data)))
			if owner := string(data[8:]); owner != r.GetPoller() && now.Before(until) {
				return &pollResult{page: &v.ScanStateResponse{}, owner: owner, until: until}, nil
			}
		}
		rng, err := g.stateRange(r)
		if err != nil {
			return nil, err
		}
		page, err := g.scanPage(tx.Snapshot(), r, rng)
		if err != nil {
			return nil, err
		}
		rows := page.GetEntries()
		var next time.Time
		if len(rows) > 0 {
			next = cellstate.NextAttempt(g.log.Epoch(), rows[0].GetKey())
		}
		if len(rows) == 0 || now.Before(next) {
			// Watch the same read version as the snapshot. The writer
			// changes the wake key atomically with the index.
			watch := tx.Watch(g.key(j, "wake", dueWake))
			return &pollResult{page: &v.ScanStateResponse{}, watch: watch, until: next}, nil
		}
		if until.Sub(now) < pollLease/2 {
			until = now.Add(pollLease)
			tx.Set(k, append(binary.BigEndian.AppendUint64(nil, uint64(until.UnixMicro())), r.GetPoller()...))
		}
		return &pollResult{page: page, owner: r.GetPoller(), until: until}, nil
	})
	if err != nil {
		return nil, err
	}
	q.watch, q.until, q.owner = result.watch, result.until, result.owner
	return result.page, nil
}

// wakeTimers advances the counter of a shard whose timers changed.
// Replacing a timer can bring its next attempt forward.
func (g *gateway) wakeTimers(tx fdb.Transaction, j int, keys []string) {
	if slices.ContainsFunc(keys, func(k string) bool { return strings.HasPrefix(k, dueWake) }) {
		tx.Add(g.key(j, "wake", dueWake), []byte{1, 0, 0, 0, 0, 0, 0, 0})
	}
}
