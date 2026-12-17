package main

import (
	"bytes"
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
	"google.golang.org/protobuf/proto"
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

// prefix reads exact immutable keys and checks both copies before advancing.
func (g *gateway) prefix(tx fdb.ReadTransaction, j int, after, end uint64) ([]*v.ClusterRecord, error) {
	return g.measuredPrefix(tx, j, after, end, nil)
}

func (g *gateway) measuredPrefix(tx fdb.ReadTransaction, j int, after, end uint64, stored *int) ([]*v.ClusterRecord, error) {
	if after >= end || end-after > pageSize || end > math.MaxInt64 {
		return nil, gap()
	}
	rows := tx.GetRange(fdb.KeyRange{Begin: g.key("log", j, after+1), End: g.key("log", j, end+1)}, fdb.RangeOptions{Limit: pageSize}).GetSliceOrPanic()
	if uint64(len(rows)) != end-after {
		return nil, gap()
	}
	records := make([]*v.ClusterRecord, len(rows))
	copies := make([]fdb.FutureByteSlice, len(rows))
	for i, row := range rows {
		if stored != nil {
			*stored += len(row.Value)
		}
		q := after + uint64(i) + 1
		rec := new(v.ClusterRecord)
		if !bytes.Equal(row.Key, g.key("log", j, q)) || proto.Unmarshal(row.Value, rec) != nil || !rec.HasEvent() || !valid(rec.GetStreamId()) || g.shard(rec.GetStreamId()) != j || rec.GetPosition() != g.position(j, q) || rec.GetVersion() == 0 {
			return nil, gap()
		}
		copies[i] = tx.Get(g.key("history", rec.GetStreamId(), rec.GetVersion()))
		records[i] = rec
	}
	for i, f := range copies {
		if !bytes.Equal(f.MustGet(), rows[i].Value) {
			return nil, gap()
		}
	}
	return records, nil
}

// movePage starts a new grant at each stream's first local successor.
// Installed history retains the original source even on an older delivery Gateway.
func (g *gateway) movePage(tx fdb.ReadTransaction, records []*v.ClusterRecord) ([]*v.ClusterRecord, error) {
	seen := make(map[string]bool)
	for i, r := range records {
		id, version := r.GetStreamId(), r.GetVersion()
		if seen[id] {
			continue
		}
		seen[id] = true
		if i == 0 || version == 1 {
			continue
		}
		raw := tx.Get(g.key("history", id, version-1)).MustGet()
		prev := new(v.ClusterRecord)
		if proto.Unmarshal(raw, prev) != nil || prev.GetStreamId() != id || prev.GetVersion() != version-1 || !prev.HasEvent() {
			return nil, gap()
		}
		source, _, err := store.PositionSource(prev.GetPosition())
		if err != nil || source == "" {
			return nil, gap()
		}
		if source != g.source {
			return records[:i], nil
		}
	}
	return records, nil
}

func (l lane) validAt(tail uint64) bool {
	return l.validWidth(tail, pageSize)
}

// A restarted reader must honor the full grant even if wide pulls were disabled.
func (g *gateway) validLane(l lane, tail uint64) bool {
	if g.stamped {
		return l.validWidth(tail, widePageSize)
	}
	return l.validAt(tail)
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
	var sample *spareSample
	windowed := g.windowed || assigned >= 0
	var policy *pullPolicy
	if g.adaptive && assigned < 0 {
		policy = g.policy(name)
		windowed = policy.window()
	}
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PullResponse, error) {
		// Snapshot probes are hints only. Read the chosen lane and prefix with conflicts.
		tails := make([]fdb.FutureByteSlice, g.shards)
		lanes := make([]fdb.FutureByteSlice, g.shards)
		issue := func(first, limit int) {
			for k := first; k < limit; k++ {
				j := k
				if windowed {
					j = (start + k) % g.shards
				}
				tails[j] = tx.Snapshot().Get(g.key("counter", j))
				lanes[j] = tx.Snapshot().Get(g.key("lane", name, j))
			}
		}
		width := count
		if windowed {
			width = min(probeWidth, width)
			if g.staged {
				width = min(2, width)
			}
		}
		sample = nil
		var issued int64
		if g.spare != nil && !windowed {
			issued = time.Now().UnixNano()
		}
		issue(0, width)
		// Overlap the first probes with the conflict-tracked audit read.
		// Validate the audit before consuming any hints.
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		for i := range count {
			if i == width {
				next := g.shards
				if width < probeWidth {
					next = min(probeWidth, next)
				}
				issue(width, next)
				width = next
			}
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
			if g.spare != nil && !windowed {
				sample = g.inspect(ctx, name, l.Active.Expires.Add(-lease), start, i, tails, lanes)
				if sample != nil {
					sample.Issued = issued
					sample.Position = p.GetRecords()[0].GetPosition()
				}
			}
			return p, nil
		}
		return new(v.PullResponse), nil
	})
	// Skip idle shards on the next turn, without rewinding a concurrent poll.
	if err == nil && assigned < 0 {
		hit := false
		if out.GetGrantId() != "" {
			offset := (selected - start + g.shards) % g.shards
			turn.CompareAndSwap(ticket, ticket+uint64(offset))
			hit = offset < probeWidth
			if sample != nil && ctx.Err() == nil {
				sample.ticket = out.GetGrantId()
				g.spare(sample)
			}
		}
		changed := policy != nil && policy.observe(hit)
		if g.observed != nil {
			g.observed(name, windowed, hit, changed)
		}
	}
	return out, err
}

// reserve runs after the lane has been conflict-read and validated.
func (g *gateway) reserve(tx fdb.Transaction, name string, j int, l lane, tail uint64) (*v.PullResponse, error) {
	var err error
	width := uint64(pageSize)
	if g.widePull {
		width = widePageSize
	}
	end := min(tail, l.Checkpoint+width)
	if l.Active != nil {
		switch {
		case g.stamped || g.moveBoundary:
			end = l.Active.End
		case g.singleOnExpiry:
			end = l.Checkpoint + 1
		}
	}
	var records []*v.ClusterRecord
	if g.stamped {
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
	} else {
		records, err = g.prefix(tx, j, l.Checkpoint, end)
	}
	if err != nil {
		return nil, err
	}
	if g.moveBoundary && l.Active == nil {
		records, err = g.movePage(tx, records)
		if err != nil {
			return nil, err
		}
		end = l.Checkpoint + uint64(len(records))
	}
	l.Generation++
	l.Active = &grant{Source: g.source, Subscriber: name, Nonce: rand.Text(), Shard: j, Generation: l.Generation, After: l.Checkpoint, End: end, Expires: g.now().UTC().Add(lease)}
	if g.stamped {
		l.Active.Start = l.Position
		l.Active.Stop = records[len(records)-1].GetPosition()
	}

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
	if advance && !g.hybrid {
		return nil, invalid()
	}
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
		if advance || !g.stamped {
			counter = tx.Snapshot().Get(g.key("counter", ticket.Shard))
		}
		if g.stamped {
			if e := g.audited(tx); e != nil {
				return nil, e
			}
		}
		l, err := readLane(current.MustGet())
		if err != nil {
			return nil, err
		}
		if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || r.GetGrantId() != string(encode(l.Active)) {
			return nil, connect.NewError(connect.CodeAborted, "stale grant")
		}
		if g.stamped {
			if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
				return nil, gap()
			}
			if _, e := g.stamp(ticket.Shard, ticket.Stop); e != nil {
				return nil, gap()
			}
			l.Position = l.Active.Stop
		} else {
			tail, err := number(counter.MustGet())
			if err != nil || !l.validAt(tail) {
				return nil, gap()
			}
			if _, err = g.prefix(tx, ticket.Shard, ticket.After, ticket.End); err != nil {
				return nil, err
			}
		}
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
	if g.stamped {
		return g.passedStamp(ctx, name, r.GetToken(), local)
	}
	keys, err := store.ParseToken(local)
	if err != nil || store.ScopePosition(g.source, store.FormatToken(keys...)) != r.GetToken() {
		return nil, invalid()
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.PassedResponse, error) {
		passed := true
		for _, k := range keys {
			j := int(k.Shard)
			if j >= g.shards || k.Seq > math.MaxInt64 {
				return nil, invalid()
			}
			tail, err := number(tx.Get(g.key("counter", j)).MustGet())
			if err != nil {
				return nil, err
			}
			if k.Seq > tail {
				return nil, invalid()
			}
			if _, err = g.prefix(tx, j, k.Seq-1, k.Seq); err != nil {
				return nil, err
			}
			l, err := readLane(tx.Get(g.key("lane", name, j)).MustGet())
			if err != nil || !l.validAt(tail) {
				return nil, gap()
			}
			passed = passed && l.Checkpoint >= k.Seq
		}
		return v.PassedResponse_builder{Passed: passed}.Build(), nil
	})
}
