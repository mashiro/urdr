package main

import (
	"context"
	"encoding/binary"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// commitStampedGroup shares one stamp across a bounded FIFO prefix of
// distinct streams. Each event retains a unique ordinal. A retry must
// reconstruct the responses and offsets from the new transaction.
func (g *gateway) commitStampedGroup(jobs []*job, timing *writeClock) groupResults {
	if timing != nil {
		timing.start = time.Now()
	}
	type read struct {
		head, key       fdb.Key
		h, o            fdb.FutureByteSlice
		headData, prior []byte
		absentThrough   uint64
	}
	firstAttempt, hinted := true, false
	var confirmed []uint64
	var cache *headCache
	var bodies [][]byte
	if g.hint != nil && g.index != nil && g.hybrid {
		cache = g.hint.heads
	}
	var future fdb.FutureKey
	last := make([]uint16, len(jobs))
	stage := func(tx fdb.Transaction) (*groupResults, error) {
		future = nil
		hinted = false
		var cached [][]byte
		if cache != nil {
			bodies = make([][]byte, len(jobs))
			if firstAttempt {
				var version int64
				version, cached = cache.lookup(jobs, g.now())
				if version > 0 {
					tx.SetReadVersion(version)
					firstAttempt = false
					hinted = true
				}
			}
		}
		if firstAttempt && g.hint != nil {
			if v := g.hint.version(g.now()); v > 0 {
				tx.SetReadVersion(v)
				hinted = true
				g.hint.used.Add(1)
			}
			firstAttempt = false
		}
		if g.index != nil {
			confirmed = make([]uint64, len(jobs))
		}
		if timing != nil {
			timing.attempts++
		}
		reads := make([]read, len(jobs))
		for i, x := range jobs {
			id := x.r.GetStreamId()
			h, k := g.key("head", id), g.key("outcome", id, x.r.GetCommandId())
			if cached != nil && cached[i] != nil {
				if err := tx.AddReadConflictKey(h); err != nil {
					return nil, err
				}
				reads[i] = read{head: h, key: k, headData: cached[i]}
			} else {
				reads[i] = read{head: h, key: k, h: tx.Get(h)}
			}
			if g.index == nil {
				reads[i].o = tx.Get(k)
			} else if g.index.parallel && x.r.GetExpectedVersion() > 0 {
				reads[i].absentThrough = g.index.absentThrough(id, x.r.GetCommandId())
				if reads[i].absentThrough == 0 {
					reads[i].o = tx.Get(k)
					g.index.early.Add(1)
				}
			}
		}
		if g.index != nil {
			for i, x := range jobs {
				a := &reads[i]
				if a.h != nil {
					a.headData = a.h.MustGet()
				}
				_, count, e := g.splitHead(a.headData)
				if e != nil {
					return nil, e
				}
				confirmed[i] = count + 1
				if a.o != nil {
					continue
				}
				absent := a.absentThrough == count
				if a.absentThrough == 0 {
					absent = g.index.absent(x.r.GetStreamId(), x.r.GetCommandId(), count)
				}
				if absent {
					g.index.skipped.Add(1)
				} else {
					a.o = tx.Get(a.key)
				}
			}
		}
		for i, a := range reads {
			if a.o == nil {
				continue
			}
			reads[i].prior = a.o.MustGet()
			if reads[i].prior == nil && g.index == nil {
				reads[i].headData = a.h.MustGet()
			}
		}
		if timing != nil {
			timing.read = time.Now()
		}
		var next uint16
		answers := make(groupResults, len(jobs))
		for i, x := range jobs {
			r := x.r
			j := g.shard(r.GetStreamId())
			a := reads[i]
			if raw := a.prior; raw != nil {
				answers[i].out, answers[i].err = g.outcome(j, raw, r.GetCommand(), r.GetPayload())
				continue
			}
			var body *[]byte
			if cache != nil {
				body = &bodies[i]
			}
			out, e := g.stageStamped(tx, j, r, a.head, a.key, a.headData, next, body)
			if e != nil {
				return nil, e
			}
			answers[i].out = out
			if n := len(r.GetEvents()); n > 0 {
				next += uint16(n)
				last[i] = next - 1
			}
		}
		if next > 0 {
			future = tx.GetVersionstamp()
		}
		if timing != nil {
			timing.staged = time.Now()
		}
		return &answers, nil
	}
	results, err := run(context.Background(), g.db.Transact, stage)
	// A caller may already have seen a newer write than the hint.
	// A version mismatch aborts staging before commit. Try the whole
	// group with a current view before falling back to individual writes.
	if hinted && connect.CodeOf(err) == connect.CodeAborted {
		results, err = run(context.Background(), g.db.Transact, stage)
	}
	if err == nil && g.index != nil {
		for i, res := range *results {
			if res.err == nil && !res.out.GetReplayed() {
				r := jobs[i].r
				g.index.confirm(r.GetStreamId(), r.GetCommandId(), confirmed[i])
			}
		}
	}
	if err == nil && future == nil {
		return *results
	}
	if err == nil {
		stamp, e := future.Get()
		if timing != nil {
			timing.committed = time.Now()
		}
		if e == nil && len(stamp) == 10 {
			if cache != nil {
				cache.publish(jobs, bodies, stamp, last, g.now())
			}
			if g.hint != nil {
				g.hint.observe(int64(binary.BigEndian.Uint64(stamp)), g.now())
			}
			for i, res := range *results {
				if res.err == nil && !res.out.GetReplayed() && len(jobs[i].r.GetEvents()) != 0 {
					res.out.SetToken(g.token(g.shard(jobs[i].r.GetStreamId()), binary.BigEndian.AppendUint16(stamp, last[i])))
				}
			}
			return *results
		}
		err = connect.NewError(connect.CodeUnavailable, "unresolved group stamp")
	}
	// A stale member or a bad encoding aborts staging. Retry independently
	// so unrelated streams can still progress. Leave uncertain commits to
	// normal command-ID recovery at the caller.
	answers := make(groupResults, len(jobs))
	for i, x := range jobs {
		if connect.CodeOf(err) == connect.CodeUnavailable {
			answers[i].err = err
		} else {
			answers[i].out, answers[i].err = g.commitStamped(x.ctx, x.r)
		}
	}
	return answers
}
