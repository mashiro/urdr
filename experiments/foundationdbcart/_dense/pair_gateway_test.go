//go:build denseprofile

package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	random "math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

const (
	pairStored = 1 << 20
	pairWire   = pairStored + 32<<10
	singleWire = pageSize*maxValue + 32<<10
	pairTime   = 100 * time.Millisecond
)

type pairResult []*v.PullResponse

var singleOnly = errors.New("retry with one lane")

func frame(out pairResult) []byte {
	var data []byte
	for _, entry := range out {
		msg, e := proto.Marshal(entry)
		if e != nil {
			panic(e)
		}
		var ticket grant
		if err := json.Unmarshal([]byte(entry.GetGrantId()), &ticket); err != nil {
			panic(err)
		}
		data = binary.BigEndian.AppendUint64(data, uint64(ticket.Expires.UnixNano()))
		data = binary.BigEndian.AppendUint32(data, uint32(len(msg)))
		data = append(data, msg...)
	}
	return data
}

func (g *gateway) pullPair(ctx context.Context, name string, width int) (pairResult, error) {
	if !valid(name) || width < 1 || width > 2 {
		return nil, invalid()
	}
	single := func() (pairResult, error) {
		r, e := g.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
		if e != nil || r.GetGrantId() == "" {
			return nil, e
		}
		return pairResult{r}, nil
	}
	if width == 1 {
		return single()
	}
	initial := new(atomic.Uint64)
	initial.Store(random.Uint64N(uint64(g.shards)))
	cursor, _ := g.turns.LoadOrStore(name, initial)
	turn := cursor.(*atomic.Uint64)
	ticket := turn.Load()
	start := int((ticket + 1) % uint64(g.shards))
	last := 0
	raw, e := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		if e := tx.Options().SetRetryLimit(0); e != nil {
			return nil, e
		}
		if e := tx.Options().SetTimeout(500); e != nil {
			return nil, e
		}
		if e := tx.Options().SetSizeLimit(256 << 10); e != nil {
			return nil, e
		}
		began := time.Now()
		tails, lanes := make([]fdb.FutureByteSlice, g.shards), make([]fdb.FutureByteSlice, g.shards)
		if probe != nil {
			probe(name, 0, 2*g.shards)
		}
		for j := range tails {
			tails[j] = tx.Snapshot().Get(g.key("counter", j))
			lanes[j] = tx.Snapshot().Get(g.key("lane", name, j))
		}
		var out pairResult
		var chosen []lane
		count, stored := 0, 0
		for i := range tails {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			j := (start + i) % g.shards
			if len(out) > 0 && (count == pageSize || stored >= pairStored || !readyPair(tails[j], lanes[j]) || time.Since(began) >= pairTime) {
				break
			}
			if probe != nil {
				probe(name, 0, 0)
			}
			tail, e := number(tails[j].MustGet())
			if e != nil {
				return nil, e
			}
			hint, e := readLane(lanes[j].MustGet())
			if e != nil || !g.validPairLane(hint, tail, name, j) {
				return nil, gap()
			}
			if !hint.available(tail, g.now()) {
				continue
			}
			l, e := readLane(tx.Get(g.key("lane", name, j)).MustGet())
			if e != nil || !g.validPairLane(l, tail, name, j) || l.Generation == math.MaxUint64 {
				return nil, gap()
			}
			if !l.available(tail, g.now()) {
				break
			}
			end := min(tail, l.Checkpoint+pageSize)
			if int(end-l.Checkpoint) > pageSize-count {
				break
			}
			records, e := g.measuredPrefix(tx, j, l.Checkpoint, end, &stored)
			if e != nil {
				return nil, e
			}
			if len(out) > 0 && stored > pairStored {
				break
			}
			count += len(records)
			l.Generation++
			l.Active = &grant{Source: g.source, Subscriber: name, Nonce: rand.Text(), Shard: j, Generation: l.Generation, After: l.Checkpoint, End: end, Expires: g.now().UTC().Add(lease)}
			entry := v.PullResponse_builder{GrantId: string(encode(l.Active)), Records: records}.Build()
			if proto.Size(entry)+12 > singleWire {
				return nil, gap()
			}
			if len(out) > 0 && proto.Size(out[0])+proto.Size(entry)+24 > pairWire {
				break
			}
			chosen = append(chosen, l)
			out = append(out, entry)
			last = i
			if len(out) == 2 {
				break
			}
		}
		if len(out) > 0 && time.Since(began) >= pairTime {
			return nil, singleOnly
		}
		for _, l := range chosen {
			tx.Set(g.key("lane", name, l.Active.Shard), encode(l))
		}
		if len(out) > 0 && tx.GetApproximateSize().MustGet() > 256<<10 {
			return nil, singleOnly
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(out) > 0 && time.Since(began) >= pairTime {
			return nil, singleOnly
		}
		return out, nil
	})
	if code, ok := e.(fdb.Error); ok && code.Code == 1020 || errors.Is(e, singleOnly) {
		return single()
	}
	if e != nil {
		return nil, e
	}
	out := raw.(pairResult)
	if len(out) > 0 {
		turn.CompareAndSwap(ticket, ticket+uint64(last+1))
	}
	return out, nil
}

func readyPair(tail, l fdb.FutureByteSlice) bool { return tail.IsReady() && l.IsReady() }

func (g *gateway) validPairLane(l lane, tail uint64, name string, j int) bool {
	a := l.Active
	return l.validAt(tail) && (a == nil || a.Source == g.source && a.Subscriber == name && a.Shard == j && !a.Expires.IsZero())
}
