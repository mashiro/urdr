//go:build fdb

package fdbcell

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"math"
	random "math/rand/v2"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

const (
	widePageSize = 256
	lease        = 10 * time.Second
	skew         = 250 * time.Millisecond
)

type lane struct {
	Position               string `json:",omitempty"`
	Checkpoint, Generation uint64
	Active                 *grant
}

type grant struct {
	Start, Stop               string `json:",omitempty"`
	Source, Subscriber, Nonce string
	Shard                     int
	Generation, After, End    uint64
	Expires                   time.Time
}

func encode(x any) []byte {
	b, err := json.Marshal(x)
	if err != nil {
		panic(err)
	}
	return b
}

func readLane(raw []byte) (lane, error) {
	var l lane
	if raw != nil && (json.Unmarshal(raw, &l) != nil || l.Generation == 0 || l.Checkpoint > math.MaxInt64) {
		return l, gap()
	}
	return l, nil
}

func (g *gateway) validLane(l lane, tail uint64) bool {
	return l.validWidth(tail, widePageSize)
}

func (l lane) validWidth(tail, width uint64) bool {
	if l.Checkpoint > tail {
		return false
	}
	a := l.Active
	return a == nil || (a.Generation == l.Generation && a.After == l.Checkpoint && a.End > a.After && a.End <= tail && a.End-a.After <= width && a.Nonce != "")
}

func (l lane) available(tail uint64, now time.Time) bool {
	return l.Checkpoint < tail && (l.Active == nil || !now.Before(l.Active.Expires.Add(skew)))
}

func (g *gateway) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	return g.pull(ctx, r, -1)
}

// pull limits discovery to one shard for a dedicated copier. All
// consumers still compete for the same durable grants.
func (g *gateway) pull(ctx context.Context, r *v.PullRequest, assigned int) (*v.PullResponse, error) {
	name := r.GetSubscriber()
	if !valid(name) || assigned < -1 || assigned >= g.shards {
		return nil, invalid()
	}
	var turn *atomic.Uint64
	var ticket uint64
	start, count := assigned, 1
	if assigned < 0 {
		initial := new(atomic.Uint64)
		initial.Store(random.Uint64N(uint64(g.shards)))
		cursor, _ := g.turns.LoadOrStore(name, initial)
		turn = cursor.(*atomic.Uint64)
		ticket = turn.Add(1)
		start = int(ticket % uint64(g.shards))
		count = g.shards
	}
	selected := start
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PullResponse, error) {
		// Snapshot probes are hints only. Read the chosen lane and prefix with conflicts.
		tails := make([]fdb.FutureByteSlice, g.shards)
		lanes := make([]fdb.FutureByteSlice, g.shards)
		for k := range count {
			j := (start + k) % g.shards
			tails[j] = tx.Snapshot().Get(g.key("counter", j))
			lanes[j] = tx.Snapshot().Get(g.key("lane", name, j))
		}
		// Overlap the first probes with the conflict-tracked audit read.
		// Validate the audit before consuming any hints.
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		for i := range count {
			j := (start + i) % g.shards
			tail, err := g.total(tails[j].MustGet())
			if err != nil {
				return nil, err
			}
			hint, err := readLane(lanes[j].MustGet())
			if err != nil || !g.validLane(hint, tail) {
				return nil, gap()
			}
			if !hint.available(tail, g.now()) {
				continue
			}
			key := g.key("lane", name, j)
			l, err := readLane(tx.Get(key).MustGet())
			if err != nil || l.Generation == math.MaxUint64 {
				return nil, gap()
			}
			if !l.available(tail, g.now()) {
				continue
			}
			p, err := g.reserve(tx, name, j, l, tail)
			if err != nil {
				return nil, err
			}
			selected = j
			return p, nil
		}
		return new(v.PullResponse), nil
	})
	// Skip idle shards on the next turn, without rewinding a concurrent poll.
	if err == nil && assigned < 0 {
		if out.GetGrantId() != "" {
			offset := (selected - start + g.shards) % g.shards
			turn.CompareAndSwap(ticket, ticket+uint64(offset))
		}
	}
	return out, err
}

// reserve runs after the lane has been conflict-read and validated.
func (g *gateway) reserve(tx fdb.Transaction, name string, j int, l lane, tail uint64) (*v.PullResponse, error) {
	var err error
	end := min(tail, l.Checkpoint+widePageSize)
	if l.Active != nil {
		end = l.Active.End
	}
	var records []*v.ClusterRecord
	if (l.Checkpoint == 0) != (l.Position == "") {
		return nil, gap()
	}
	records, err = g.stampedPage(tx, j, l.Position, int(end-l.Checkpoint), false)
	if err != nil {
		return nil, err
	}
	end = l.Checkpoint + uint64(len(records))
	if l.Active != nil && (l.Active.End != end || l.Active.Start != l.Position || l.Active.Stop != records[len(records)-1].GetPosition()) {
		return nil, gap()
	}
	l.Generation++
	l.Active = &grant{Source: g.source, Subscriber: name, Nonce: rand.Text(), Shard: j, Generation: l.Generation, After: l.Checkpoint, End: end, Expires: g.now().UTC().Add(lease)}
	l.Active.Start = l.Position
	l.Active.Stop = records[len(records)-1].GetPosition()

	tx.Set(g.key("lane", name, j), encode(l))
	return v.PullResponse_builder{GrantId: string(encode(l.Active)), Records: records}.Build(), nil
}

func (g *gateway) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	_, err := g.ack(ctx, r, false)
	if err != nil {
		return nil, err
	}
	return new(v.AckResponse), nil
}

// ack can move directly to the next grant on the same shard. A failed
// transaction leaves the old page eligible for redelivery after expiry.
func (g *gateway) ack(ctx context.Context, r *v.AckRequest, advance bool) (*v.PullResponse, error) {
	name := r.GetSubscriber()
	var ticket grant
	if !valid(name) || len(r.GetGrantId()) > 8192 || json.Unmarshal([]byte(r.GetGrantId()), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return nil, invalid()
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PullResponse, error) {
		key := g.key("lane", name, ticket.Shard)
		current := tx.Get(key)
		// Launch both reads together. Concurrent appends can only raise the tail.
		var counter fdb.FutureByteSlice
		if advance {
			counter = tx.Snapshot().Get(g.key("counter", ticket.Shard))
		}
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		l, err := readLane(current.MustGet())
		if err != nil {
			return nil, err
		}
		if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || r.GetGrantId() != string(encode(l.Active)) {
			return nil, connect.NewError(connect.CodeAborted, "stale grant")
		}
		if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
			return nil, gap()
		}
		if _, e := g.stamp(ticket.Shard, ticket.Stop); e != nil {
			return nil, gap()
		}
		l.Position = l.Active.Stop
		if !g.now().Add(skew).Before(ticket.Expires) {
			return nil, connect.NewError(connect.CodeAborted, "expired grant")
		}
		l.Checkpoint = l.Active.End
		l.Active = nil
		if advance {
			tail, e := g.total(counter.MustGet())
			if e != nil || tail < l.Checkpoint {
				return nil, gap()
			}
			if tail > l.Checkpoint {
				if l.Generation == math.MaxUint64 {
					return nil, gap()
				}
				p, e := g.reserve(tx, name, ticket.Shard, l, tail)
				if e != nil {
					return nil, e
				}
				if !g.now().Add(skew).Before(ticket.Expires) {
					return nil, connect.NewError(connect.CodeAborted, "expired grant")
				}
				return p, nil
			}
		}
		tx.Set(key, encode(l))
		return new(v.PullResponse), nil
	})
}

func (g *gateway) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	name := r.GetSubscriber()
	local, err := store.LocalPosition(g.source, r.GetToken())
	if err != nil || !valid(name) || local == "" || len(local) > g.shards*32 {
		return nil, invalid()
	}
	return g.passedStamp(ctx, name, r.GetToken(), local)
}
