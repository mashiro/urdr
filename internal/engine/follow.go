package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

const pollInterval = 100 * time.Millisecond

const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

// ApplyError identifies the event blocking reactor progress.
type ApplyError struct {
	Key store.EventKey
	Err error
}

func (e ApplyError) Error() string { return e.Err.Error() }
func (e ApplyError) Unwrap() error { return e.Err }

// ShardGroups splits shards [0..total-1] evenly into n non-empty groups.
func ShardGroups(total, n int) [][]int16 {
	if total < 1 {
		total = 1
	}
	if n < 1 {
		n = 1
	}
	if n > total {
		n = total
	}
	groups := make([][]int16, n)
	for sh := range total {
		g := sh % n
		groups[g] = append(groups[g], int16(sh))
	}
	return groups
}

type roundKey struct {
	name  string
	shard int16
}

type rounds struct {
	mu sync.Mutex
	m  map[roundKey]*round
}

type round struct {
	maxSeq   uint64
	done     chan struct{}
	recorded bool
}

func (rs *rounds) begin(rk roundKey, records []store.Record) *round {
	var maxSeq uint64
	if len(records) > 0 {
		maxSeq = records[len(records)-1].Seq
	}
	r := &round{maxSeq: maxSeq, done: make(chan struct{})}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.m == nil {
		rs.m = map[roundKey]*round{}
	}
	rs.m[rk] = r
	return r
}

func (rs *rounds) of(rk roundKey) *round {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.m[rk]
}

func (r *round) end(recorded bool) {
	r.recorded = recorded
	close(r.done)
}

func (r *round) ended() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

func (r *round) passes(ctx context.Context, seq uint64) bool {
	if r.maxSeq < seq {
		return false
	}
	select {
	case <-r.done:
		return r.recorded
	case <-ctx.Done():
		return false
	}
}

// React runs a sharded reactor across workers shard groups until ctx ends.
func (e *Engine) React(ctx context.Context, reactor string, workers int, limit int, passed Passed,
	react store.ReactFunc, setErr func(store.EventKey, error) (paused bool)) {
	groups := ShardGroups(e.Store.Shards(), workers)
	members, leave := e.joinWorkers(ctx, "urdr:react:"+reactor, len(groups))
	defer leave()
	var wg sync.WaitGroup
	for gi, group := range groups {
		leaseName := fmt.Sprintf("urdr:react:%s:g%d", reactor, gi)
		wg.Go(func() {
			e.runReactGroup(ctx, members, gi, reactor, leaseName, group, limit, passed, react, setErr)
		})
	}
	wg.Wait()
}

func (e *Engine) runReactGroup(ctx context.Context, members *membership, group int, reactor, leaseName string, shards []int16, limit int, passed Passed,
	react store.ReactFunc, setErr func(store.EventKey, error) (paused bool)) {
	backoffs := map[int16]time.Duration{}
	for ctx.Err() == nil {
		delay := e.withGroupLease(ctx, members, group, leaseName, func(owned context.Context) time.Duration {
			e.reactLoop(owned, reactor, shards, limit, passed, react, setErr, backoffs)
			return 100 * time.Millisecond
		})
		if delay > 0 && !Sleep(ctx, delay) {
			return
		}
	}
}

func (e *Engine) reactLoop(ctx context.Context, reactor string, shards []int16, limit int, passed Passed,
	react store.ReactFunc, setErr func(store.EventKey, error) (paused bool), backoffs map[int16]time.Duration) {
	w := waiter{e: e}
	lag := newLag(e, reactor, shards)
	// pos is where the reactor is on a shard, while the loop knows: after
	// a round, or a statement that passes events, left it nothing, and
	// until anything else happens to the shard or the positions are read.
	// A round for events of the process's own after it needs no read.
	pos := map[int16]uint64{}
	var last uint64
	var pending *round
	handle := react
	react = func(ctx context.Context, records []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
		if len(records) > 0 {
			last = records[len(records)-1].Seq
			if pending == nil {
				pending = e.rounds.begin(roundKey{name: reactor, shard: records[0].Shard}, records)
			}
		}
		return handle(ctx, records, steps)
	}
	for ctx.Err() == nil {
		woken, _ := e.lagged.waitGen()
		resumedNow, resumeGen := e.resumed.waitGen()
		resumed := resumedNow.done

		// Whether the reactor is paused is not asked here: a round on a
		// shard that is behind tells, and a paused reactor that is behind
		// on none has nothing to hold back.
		behind, err := lag.behind(ctx, resumeGen)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.WarnContext(ctx, "urdr: checking reactor behind shards failed; retrying", "reactor", reactor, "err", err)
			if !Sleep(ctx, retryDelay) {
				return
			}
			continue
		}

		if !lag.fast {
			// A pause, a reset or a skipped event may be why they were read.
			// On the shards the reactor has nothing left on, it is where
			// they were read to be, and no reaction to what comes after
			// was begun.
			// A paused reactor has none: a round's read is what tells it
			// so before a reaction.
			clear(pos)
			maps.Copy(pos, lag.positions)
		}
		didWork := false
		hadMore := false
		isPaused := false
		for _, sh := range behind {
			if ctx.Err() != nil {
				return
			}
			noticed := e.Resumed()
			at, known := pos[sh]
			delete(pos, sh)
			// The events the process appended itself since the reactor
			// caught up, when the reactor takes none of them, are passed in
			// one statement that reads none, with no round. The statement
			// moves the position only from where the process thinks it is,
			// and while the reactor is not paused: a round follows when it
			// does not.
			if from, to := lag.caughtUp[sh], lag.at[sh]; e.heads.passes(sh, from, to, passed) {
				if ok, err := e.Store.PassShard(ctx, reactor, sh, from, to); err == nil && ok {
					delete(backoffs, sh)
					setErr(store.EventKey{Shard: sh}, nil)
					lag.caught(sh)
					pos[sh] = to
					continue
				}
				known = false
			}
			// The events the process appended itself after the reactor's
			// position, which the loop knows, need no read: the process has
			// them as a read would give them, no reaction to them was begun
			// that could have recorded a step, and the progress tells of a
			// position that moved and of a pause.
			var n, done int
			var paused bool
			var err error
			last = 0
			if e.resumed.generation() != resumeGen {
				// Paused, perhaps, since the positions were looked at.
				known = false
			}
			var own []store.Record
			if known {
				own = e.heads.records(sh, at, lag.at[sh])
			}
			if len(own) > 0 && len(own) <= limit {
				n = len(own)
				done, paused, err = e.Store.ReactRecords(ctx, reactor, sh, at, own, react)
			} else {
				n, done, paused, err = e.Store.ReactShard(ctx, reactor, sh, limit, react)
			}
			if pending != nil {
				pending.end(err == nil && !paused && done == n)
				pending = nil
			}
			if ctx.Err() != nil {
				return
			}
			if paused {
				isPaused = true
				break
			}
			if err == nil {
				delete(backoffs, sh)
				setErr(store.EventKey{Shard: sh}, nil)
				if n > 0 {
					didWork = true
					if n == limit || done < n {
						hadMore = true
					}
				}
				if n < limit && done == n {
					lag.caught(sh)
					if n > 0 && last > 0 {
						pos[sh] = last
					}
				}
				continue
			}
			var ae ApplyError
			if !errors.As(err, &ae) {
				slog.WarnContext(ctx, "urdr: reacting on shard failed; retrying", "reactor", reactor, "shard", sh, "err", err)
				if !Sleep(ctx, retryDelay) {
					return
				}
				continue
			}
			if setErr(ae.Key, ae.Err) {
				isPaused = true
				break
			}
			bo := min(max(backoffs[sh]*2, minRetry), maxRetry)
			backoffs[sh] = bo
			slog.WarnContext(ctx, "urdr: a reaction failed; retrying", "reactor", reactor, "shard", sh, "in", bo, "err", ae.Err)
			if !e.backOff(ctx, reactor, ae.Key, bo, noticed, func(ctx context.Context) bool {
				names, err := e.Store.Paused(ctx)
				return err == nil && slices.Contains(names, reactor)
			}) {
				return
			}
			didWork = true
		}

		if isPaused {
			clear(backoffs)
			for _, sh := range shards {
				setErr(store.EventKey{Shard: sh}, nil)
			}
			if !w.resume(ctx, resumed) {
				return
			}
			continue
		}
		if hadMore || didWork {
			continue
		}
		if !w.waitAny(ctx, woken.done, resumed) {
			return
		}
	}
}

func (e *Engine) backOff(ctx context.Context, name string, key store.EventKey, d time.Duration,
	noticed <-chan struct{}, paused func(context.Context) bool) bool {
	spanName, opts := tracing.Named("urdr.backoff", name, true)
	ctx, span := e.Tracer.Start(ctx, spanName, opts...)
	defer span.End()
	if span.IsRecording() {
		span.SetAttributes(attribute.String("urdr.event_key", key.String()), attribute.Float64("urdr.backoff", d.Seconds()))
	}
	t := time.NewTimer(d)
	defer t.Stop()
	told := false
	select {
	case <-noticed:
		told = true
	default:
	}
	for ; ; told = true {
		resumed := e.Resumed()
		if passed, err := e.Store.Reached(ctx, name, []store.EventKey{key}); err == nil && passed {
			return true
		}
		if told && paused != nil && paused(ctx) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		case <-resumed:
		}
	}
}

// Await waits until the named reactor has passed every (shard, seq)
// encoded in token. Returns
// store.ErrUnknownPosition if token references a seq beyond its shard head.
func (e *Engine) Await(ctx context.Context, name string, token string) (err error) {
	local, err := e.LocalToken(ctx, token)
	if err != nil {
		return err
	}
	keys, err := store.ParseToken(local)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	before := make(map[int16]*round, len(keys))
	for _, k := range keys {
		r := e.rounds.of(roundKey{name: name, shard: k.Shard})
		if r != nil && r.ended() {
			before[k.Shard] = r
		}
	}

	spanName, opts := tracing.Named("urdr.await", name, false)
	ctx, span := e.Tracer.Start(ctx, spanName, opts...)
	polls, here := 0, false
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.String("urdr.token", token), attribute.Int("urdr.polls", polls))
			if here {
				span.SetAttributes(attribute.Bool("urdr.local", true))
			}
		}
		tracing.End(span, err)
	}()

	w := waiter{e: e}
	for {
		woken, _ := e.advanced.waitGen()
		// Fast local shortcut when a single-shard round in this process
		// already read and committed past the requested key.
		if len(keys) == 1 {
			k := keys[0]
			if r := e.rounds.of(roundKey{name: name, shard: k.Shard}); r != nil && r != before[k.Shard] {
				if r.passes(ctx, k.Seq) {
					here = true
					return nil
				}
				if err := ctx.Err(); err != nil {
					return err
				}
			}
		}
		polls++
		reached, err := e.progress.reached(ctx, name, keys, e.Store.FollowerPositions)
		if err != nil || reached {
			return err
		}
		if !w.wait(ctx, woken.done) {
			return ctx.Err()
		}
		if n, at, ok := woken.told(); ok {
			tracing.Notified(span, n, at, time.Time{})
		}
	}
}

// Tail streams every event after cursor on shards (all shards when empty),
// sharing concurrent reads at identical (cursor, shards) keys.
func (e *Engine) Tail(ctx context.Context, cursor logcursor.Cursor, shards []int16, send func(store.Record, logcursor.Cursor) error) error {
	w := waiter{e: e}
	cur := cursor.Clone()
	for {
		woken, gen := e.wake.waitGen()
		records, next, err := e.tails.read(ctx, e, cur, shards, gen)
		if err != nil {
			return err
		}
		for _, r := range records {
			if r.Seq > cur[r.Shard] {
				cur[r.Shard] = r.Seq
			}
			if err := send(r, cur); err != nil {
				return err
			}
		}
		cur = next
		if len(records) == BatchSize {
			continue
		}
		if !w.wait(ctx, woken.done) {
			return ctx.Err()
		}
	}
}

type waiter struct {
	e *Engine
}

func (w *waiter) wait(ctx context.Context, woken <-chan struct{}) bool {
	return w.waitAny(ctx, woken, nil)
}

func (w *waiter) waitAny(ctx context.Context, a, b <-chan struct{}) bool {
	var timeout <-chan time.Time
	if !w.e.listening.Load() {
		t := time.NewTimer(pollInterval)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-a:
	case <-b:
	case <-timeout:
	}
	return true
}

func (w *waiter) resume(ctx context.Context, resumed <-chan struct{}) bool {
	// Notices reduce latency but can be lost or coalesced, including when a
	// failure is created and cleared between database polls. A stopped worker
	// must periodically reconcile its state even while its listener is live.
	t := time.NewTimer(time.Second)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-resumed:
	case <-t.C:
	}
	return true
}

type sharedReads struct {
	mu    sync.Mutex
	reads map[string]*sharedRead
}

type sharedRead struct {
	gen     uint64
	joined  int
	done    chan struct{}
	records []store.Record
	next    logcursor.Cursor
	err     error
}

func tailKey(cursor logcursor.Cursor, shards []int16) string {
	enc := cursor.Encode()
	if len(shards) == 0 {
		return enc
	}
	var b strings.Builder
	b.WriteString(enc)
	b.WriteByte('|')
	for i, sh := range shards {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(int(sh)))
	}
	return b.String()
}

func (s *sharedReads) read(ctx context.Context, e *Engine, cursor logcursor.Cursor, shards []int16, gen uint64) ([]store.Record, logcursor.Cursor, error) {
	key := tailKey(cursor, shards)
	for {
		s.mu.Lock()
		r, ok := s.reads[key]
		if !ok || r.gen < gen {
			break
		}
		r.joined++
		s.mu.Unlock()
		select {
		case <-r.done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		if _, ended := ContextCode(r.err); ended && ctx.Err() == nil {
			continue
		}
		return r.records, r.next.Clone(), r.err
	}
	r := &sharedRead{gen: e.wake.generation(), done: make(chan struct{})}
	if s.reads == nil {
		s.reads = map[string]*sharedRead{}
	}
	s.reads[key] = r
	s.mu.Unlock()
	r.records, r.next, r.err = e.Store.ReadAfter(ctx, cursor, shards, BatchSize)
	s.mu.Lock()
	if s.reads[key] == r {
		delete(s.reads, key)
	}
	s.mu.Unlock()
	close(r.done)
	return r.records, r.next.Clone(), r.err
}

// LocalToken checks that a consistency token belongs to this database.
func (e *Engine) LocalToken(ctx context.Context, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	source, err := e.Store.Source(ctx)
	if err != nil {
		return "", Failure(err)
	}
	local, err := store.LocalPosition(source, token)
	if err != nil {
		return "", connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	if _, err := store.ParseToken(local); err != nil {
		return "", connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	return local, nil
}
