package foundationdb

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// closed reports an error that every other write of this process gets too.
func closed(err error) bool { return errors.Is(err, errAuditHalted) || cellatomic.IsRestored(err) }

// commitStampedGroup shares one stamp across a bounded FIFO prefix of
// distinct streams. Each event retains a unique ordinal. A retry must
// reconstruct the responses and offsets from the new transaction.
func (g *gateway) commitStampedGroup(jobs []*job, holder *timing) groupResults {
	type read struct {
		head, key       fdb.Key
		h, o            fdb.FutureByteSlice
		headData, prior []byte
	}
	firstAttempt, hinted, wrote := true, false, false
	var expires time.Time
	refs := make([]store.StreamRef, len(jobs))
	for i, x := range jobs {
		refs[i] = streamRef(x.r)
	}
	var t timing
	var confirmed []uint64
	var future fdb.FutureKey
	shards := make([]int, len(jobs))
	lasts := make([]uint16, len(jobs)) // Ordinals of the last events.
	stage := func(tx fdb.Transaction) (*groupResults, error) {
		allDone := true
		for _, x := range jobs {
			if x.ctx.Err() == nil {
				allDone = false
				break
			}
		}
		if allDone {
			return nil, jobs[0].ctx.Err()
		}
		t.begin()
		future = nil
		hinted, wrote = false, false
		expires = g.tokenExpiry()
		if firstAttempt && g.hint != nil {
			if v := g.hint.version(g.clockNow()); v > 0 {
				tx.SetReadVersion(v)
				hinted = true
				t.hinted = true
				g.hint.used.Add(1)
			}
			firstAttempt = false
		}
		if g.index != nil {
			confirmed = make([]uint64, len(jobs))
		}
		admission := g.admit(tx, refs...)
		reads := make([]read, len(jobs))
		for i, x := range jobs {
			ref := refs[i]
			j := g.shard(ref)
			shards[i] = j
			h, k := g.streamKeyAt(j, "head", ref), g.streamKey("outcome", cellatomic.Home(x.r, ref), x.r.GetCommandId())
			reads[i] = read{head: h, key: k, h: tx.Get(h)}
			if x.r.HasEffect() {
				// It can have an outcome of another stream, whatever the head says.
				reads[i].o = tx.Get(k)
			}
		}
		t.issued = time.Now()
		c, err := admission.wait()
		if err != nil {
			return nil, err
		}
		for i, x := range jobs {
			a := &reads[i]
			a.headData = a.h.MustGet()
			if g.index != nil {
				_, count, e := g.splitHead(a.headData)
				if e != nil {
					return nil, e
				}
				confirmed[i] = count + 1
				if a.o == nil && !g.index.absent(streamRef(x.r), x.r.GetCommandId(), count) {
					a.o = tx.Get(a.key)
				}
			} else if a.o == nil && (x.r.GetExpectedVersion() != 0 || a.headData != nil) {
				a.o = tx.Get(a.key)
			}
		}
		for i, a := range reads {
			if a.o == nil {
				continue
			}
			reads[i].prior = a.o.MustGet()
		}
		contract, err := g.contract(tx, c)
		if err != nil {
			return nil, err
		}
		t.read = time.Now()
		var next uint16
		answers := make(groupResults, len(jobs))
		rows := make([]rowsWrite, len(jobs))
		for i, x := range jobs {
			rows[i] = g.readRows(tx, contract, x.rows, x.r)
		}
		// The outcome of an effect can be of the stream of another member. Its
		// head cannot be read any more once that one has written it.
		for i, x := range jobs {
			if raw := reads[i].prior; raw != nil {
				answers[i].out, answers[i].err = g.replay(tx, refs[i], reads[i].headData, raw, x.r)
			}
		}
		for i, x := range jobs {
			if answers[i] != (answer{}) {
				continue
			}
			r := x.r
			j := shards[i]
			a := reads[i]
			// The other members may commit. What they write makes the reads of
			// this one conflict with a newer contract.
			if err := contract.CheckDecision(c.epoch, r); err != nil {
				answers[i].err = err
				continue
			}
			out, e := g.stageStamped(tx, j, r, a.head, a.key, a.headData, next, expires)
			if e == nil {
				e = g.writeRows(tx, rows[i])
			}
			if e != nil {
				return nil, e
			}
			wrote = true
			answers[i].out = out
			if n := len(r.GetEvents()); n > 0 {
				next += uint16(n)
				lasts[i] = next - 1
			}
		}
		if next > 0 {
			future = tx.GetVersionstamp()
		}
		t.staged = time.Now()
		return &answers, nil
	}
	groupCtx, cancel := context.WithTimeout(context.Background(), packetTimeout)
	defer cancel()
	results, err := run(groupCtx, g.db.Transact, stage)
	// Only a commit with writes proves that nothing has changed since the hint.
	// Replays alone, or a failure, may come from an old view: the stream could
	// be deleted, and the Cell halted or restored since. Take a current one.
	if hinted && (err == nil && !wrote || err != nil && connect.CodeOf(err) != connect.CodeUnavailable && groupCtx.Err() == nil) {
		results, err = run(groupCtx, g.db.Transact, stage)
	}
	t.returned = time.Now()
	// The members that follow a failed group commit one by one. The
	// packet keeps the timing of the shared attempt and says it split.
	t.split = err != nil && connect.CodeOf(err) != connect.CodeUnavailable && !closed(err)
	if holder != nil {
		*holder = t
	} else {
		t.keep(jobs[0].ctx, timing.commit)
	}
	if err == nil && g.index != nil {
		for i, res := range *results {
			if res.err == nil && !res.out.GetReplayed() {
				r := jobs[i].r
				g.index.confirm(streamRef(r), r.GetCommandId(), confirmed[i])
			}
		}
	}
	if err == nil && future == nil {
		return *results
	}
	if err == nil {
		stamp, e := future.Get()
		if e == nil && len(stamp) == 10 {
			if g.hint != nil {
				g.hint.observe(int64(binary.BigEndian.Uint64(stamp)), g.clockNow())
			}
			for i, res := range *results {
				if n := len(jobs[i].r.GetEvents()); res.err == nil && !res.out.GetReplayed() && n != 0 {
					res.out.SetToken(g.tokens.Issue(g.log.Epoch(), expires, g.written(streamRef(jobs[i].r), res.out.GetVersion(), uint16(n), stamp, lasts[i])))
				}
			}
			return *results
		}
		err = connect.NewError(connect.CodeUnavailable, "unresolved group stamp")
	}
	// A stale member, bad encoding, or single-stream corruption aborts staging.
	// Retry independently in parallel so unrelated streams can still progress.
	// Leave uncertain commits and cell-wide halts to normal caller recovery.
	answers := make(groupResults, len(jobs))
	if connect.CodeOf(err) == connect.CodeUnavailable || closed(err) {
		for i := range jobs {
			answers[i].err = err
		}
		return answers
	}
	var wg sync.WaitGroup
	for i, x := range jobs {
		wg.Go(func() {
			callCtx, cancel := context.WithTimeout(x.ctx, packetTimeout)
			defer cancel()
			answers[i].out, answers[i].err = g.commitStamped(withTiming(callCtx, nil), x.r, x.rows)
		})
	}
	wg.Wait()
	return answers
}
