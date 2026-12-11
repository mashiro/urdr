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

	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

const pollInterval = 100 * time.Millisecond

const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

// ApplyError is a projection, view, or reactor failing on the event at Index
// in its shard batch.
type ApplyError struct {
	Index int
	Run   int
	Key   store.EventKey
	Err   error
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

// Project runs a sharded background projection or view across workers shard
// groups until ctx ends. Each shard group claims a distributed lease and
// processes only shards where urdr_shards.seq > urdr_followers.seq.
func (e *Engine) Project(ctx context.Context, name string, workers int, versioned bool,
	apply store.AdvanceFunc, stop, setErr func(store.EventKey, error), onCaughtUp func(context.Context)) {
	groups := ShardGroups(e.Store.Shards(), workers)
	batches := &projectBatches{apply: apply, advance: func(ctx context.Context, shards []int16, apply store.AdvanceFunc) (int, bool, error) {
		return e.advanceShards(ctx, name, shards, BatchSize, versioned, apply)
	}}
	members, leave := e.joinWorkers(ctx, "urdr:proj:"+name, len(groups))
	defer leave()
	var wg sync.WaitGroup
	for gi, group := range groups {
		leaseName := fmt.Sprintf("urdr:proj:%s:g%d", name, gi)
		wg.Go(func() {
			e.runProjectGroup(ctx, members, gi, name, leaseName, group, versioned, apply, batches, stop, setErr, onCaughtUp)
		})
	}
	wg.Wait()
	batches.wg.Wait()
}

func (e *Engine) runProjectGroup(ctx context.Context, members *membership, group int, name, leaseName string, shards []int16,
	versioned bool, apply store.AdvanceFunc, batches *projectBatches, stop, setErr func(store.EventKey, error), onCaughtUp func(context.Context)) {
	stoppedShards := map[int16]bool{}
	backoffs := map[int16]time.Duration{}
	clearStopped := func(ctx context.Context) {
		if len(stoppedShards) == 0 {
			return
		}
		fs, err := e.Store.Failures(ctx)
		if err != nil {
			return
		}
		stillStopped := map[int16]bool{}
		for _, f := range fs {
			if f.Name == name && f.Stopped {
				stillStopped[f.Key.Shard] = true
			}
		}
		for sh := range stoppedShards {
			if !stillStopped[sh] {
				delete(stoppedShards, sh)
				setErr(store.EventKey{Shard: sh}, nil)
			}
		}
	}

	for ctx.Err() == nil {
		if len(stoppedShards) > 0 {
			members.disable(group, true)
			resumed := e.resumed.wait()
			clearStopped(ctx)
			if len(stoppedShards) > 0 {
				w := waiter{e: e}
				if !w.resume(ctx, resumed) {
					return
				}
				continue
			}
		}
		members.disable(group, false)
		assigned, releaseAssignment, active := members.claim(ctx, group)
		if !active {
			return
		}
		lease, ok, err := e.Store.AcquireLease(assigned, leaseName)
		if err != nil {
			releaseAssignment()
			if !Sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		if !ok {
			releaseAssignment()
			if !Sleep(ctx, 200*time.Millisecond) {
				return
			}
			continue
		}
		lctx, cancel := context.WithCancel(assigned)
		go func() {
			select {
			case <-lease.Lost():
				cancel()
			case <-lctx.Done():
			}
		}()

		yieldDelay := e.projectLoop(lctx, name, shards, versioned, apply, batches, stop, setErr, onCaughtUp, stoppedShards, backoffs, clearStopped)
		cancel()
		releaseAssignment()
		_ = lease.Release(context.Background())
		if ctx.Err() != nil {
			return
		}
		if yieldDelay > 0 {
			if !Sleep(ctx, yieldDelay) {
				return
			}
		}
	}
}

func (e *Engine) projectLoop(ctx context.Context, name string, shards []int16, versioned bool,
	apply store.AdvanceFunc, batches *projectBatches, stop, setErr func(store.EventKey, error), onCaughtUp func(context.Context),
	stoppedShards map[int16]bool, backoffs map[int16]time.Duration, clearStopped func(context.Context)) time.Duration {
	w := waiter{e: e}
	lag := newLag(e, name, shards)
	for ctx.Err() == nil {
		woken, _ := e.lagged.waitGen()
		resumedNow, resumeGen := e.resumed.waitGen()
		resumed := resumedNow.done

		// Clear locally-stopped flags if resumed externally.
		clearStopped(ctx)

		behind, err := lag.behind(ctx, resumeGen)
		if err != nil {
			if ctx.Err() != nil {
				return 0
			}
			slog.WarnContext(ctx, "urdr: checking behind shards failed; retrying", "projection", name, "err", err)
			return retryDelay
		}

		didWork := false
		hadMore := false
		newlyStopped := false
		// Coalesce independent shards before falling back to per-shard error
		// isolation. A failed group transaction leaves every checkpoint untouched.
		behind = slices.DeleteFunc(behind, func(sh int16) bool { return stoppedShards[sh] })
		var batchFailure *ApplyError
		if len(behind) > 0 {
			n, more, err := batches.submit(ctx, behind)
			if ctx.Err() != nil {
				return 0
			}
			if err == nil {
				for _, sh := range behind {
					delete(backoffs, sh)
					setErr(store.EventKey{Shard: sh}, nil)
					if !more {
						lag.caught(sh)
					}
				}
				didWork = n > 0
				hadMore = more
				behind = nil
			} else {
				var failure ApplyError
				if errors.As(err, &failure) && failure.Run <= 1 {
					batchFailure = &failure
				}
			}
		}
		for _, sh := range behind {
			if ctx.Err() != nil {
				return 0
			}
			if stoppedShards[sh] {
				continue
			}
			var n int
			var err error
			if batchFailure != nil && batchFailure.Key.Shard == sh {
				err = *batchFailure
			} else {
				n, err = e.advanceShard(ctx, name, sh, BatchSize, versioned, apply)
			}
			if ctx.Err() != nil {
				return 0
			}
			if err == nil {
				delete(backoffs, sh)
				setErr(store.EventKey{Shard: sh}, nil)
				if n > 0 {
					didWork = true
				}
				if n == BatchSize {
					hadMore = true
				} else {
					lag.caught(sh)
				}
				continue
			}
			var ae ApplyError
			if !errors.As(err, &ae) {
				slog.WarnContext(ctx, "urdr: advancing shard failed; retrying", "projection", name, "shard", sh, "err", err)
				// Release the lease before retrying so a newer process (e.g.
				// after a schema version bump) can acquire it immediately.
				return retryDelay
			}
			// Apply events before the failing event in this shard batch.
			if ae.Index > 0 {
				if _, berr := e.advanceShard(ctx, name, sh, ae.Index, versioned, apply); berr != nil && ctx.Err() == nil && !e.Store.IsTransient(berr) {
					slog.WarnContext(ctx, "urdr: applying events before failing one failed", "projection", name, "shard", sh, "err", berr)
				}
			}
			retried := func(ae ApplyError) bool {
				return e.Store.IsTransient(ae.Err) || connect.CodeOf(ae.Err) == connect.CodeUnavailable
			}
			if ae.Run > 1 && !retried(ae) {
				one, found := ApplyError{}, false
				for range ae.Run {
					_, oerr := e.advanceShard(ctx, name, sh, 1, versioned, apply)
					if ctx.Err() != nil {
						return 0
					}
					if found = errors.As(oerr, &one); found {
						break
					}
					if oerr != nil {
						break
					}
				}
				if !found {
					didWork = true
					continue
				}
				ae = one
			}
			if retried(ae) {
				setErr(ae.Key, ae.Err)
				bo := min(max(backoffs[sh]*2, minRetry), maxRetry)
				backoffs[sh] = bo
				slog.WarnContext(ctx, "urdr: projection shard failed temporarily; retrying", "projection", name, "shard", sh, "in", bo, "err", ae.Err)
				if !e.backOff(ctx, name, tracing.KindProjection, ae.Key, bo, nil, nil) {
					return 0
				}
				didWork = true
				continue
			}
			slog.ErrorContext(ctx, "urdr: projection shard stopped on event", "projection", name, "shard", sh, "key", ae.Key, "err", ae.Err)
			stop(ae.Key, ae.Err)
			stoppedShards[sh] = true
			newlyStopped = true
			e.advanced.broadcast()
		}

		if onCaughtUp != nil && !hadMore && len(stoppedShards) == 0 {
			onCaughtUp(ctx)
		}
		if newlyStopped {
			// Release the lease so another process (e.g. a fixed deploy) can
			// take over immediately while this process waits for resume.
			return 0
		}
		if hadMore || didWork {
			continue
		}
		if !w.waitAny(ctx, woken.done, resumed) {
			return 0
		}
	}
	return 0
}

// advanceShards tracks each shard's local completion only after the entire
// transaction commits. Retried and failed attempts never satisfy Await.
func (e *Engine) advanceShards(ctx context.Context, name string, shards []int16, limit int, versioned bool, apply store.AdvanceFunc) (int, bool, error) {
	var rounds []*round
	recorded := false
	end := func(ok bool) {
		for _, r := range rounds {
			r.end(ok)
		}
		rounds = nil
	}
	defer func() { end(recorded) }()
	n, more, err := e.Store.AdvanceShards(ctx, name, shards, limit, versioned, func(ctx context.Context, tx store.Tx, records []store.Record, v *store.ProjectionVersion) error {
		end(false)
		for start := 0; start < len(records); {
			stop := start + 1
			for stop < len(records) && records[stop].Shard == records[start].Shard {
				stop++
			}
			rounds = append(rounds, e.rounds.begin(roundKey{name: name, shard: records[start].Shard}, records[start:stop]))
			start = stop
		}
		return apply(ctx, tx, records, v)
	})
	recorded = err == nil && n > 0
	return n, more, err
}

func (e *Engine) advanceShard(ctx context.Context, name string, shard int16, limit int, versioned bool, apply store.AdvanceFunc) (int, error) {
	rk := roundKey{name: name, shard: shard}
	var r *round
	recorded := false
	defer func() {
		if r != nil {
			r.end(recorded)
		}
	}()
	n, err := e.Store.AdvanceShard(ctx, name, shard, limit, versioned, func(ctx context.Context, tx store.Tx, records []store.Record, version *store.ProjectionVersion) error {
		if r != nil {
			r.end(false)
		}
		r = e.rounds.begin(rk, records)
		return apply(ctx, tx, records, version)
	})
	recorded = err == nil && n > 0
	return n, err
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
		assigned, releaseAssignment, active := members.claim(ctx, group)
		if !active {
			return
		}
		lease, ok, err := e.Store.AcquireLease(assigned, leaseName)
		if err != nil {
			releaseAssignment()
			if !Sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		if !ok {
			releaseAssignment()
			if !Sleep(ctx, 200*time.Millisecond) {
				return
			}
			continue
		}
		lctx, cancel := context.WithCancel(assigned)
		go func() {
			select {
			case <-lease.Lost():
				cancel()
			case <-lctx.Done():
			}
		}()

		e.reactLoop(lctx, reactor, shards, limit, passed, react, setErr, backoffs)
		cancel()
		releaseAssignment()
		_ = lease.Release(context.Background())
		if ctx.Err() != nil {
			return
		}
		if !Sleep(ctx, 100*time.Millisecond) {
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
	handle := react
	react = func(ctx context.Context, records []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
		if len(records) > 0 {
			last = records[len(records)-1].Seq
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
			if !e.backOff(ctx, reactor, tracing.KindReactor, ae.Key, bo, noticed, func(ctx context.Context) bool {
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

func (e *Engine) backOff(ctx context.Context, name string, kind tracing.Kind, key store.EventKey, d time.Duration,
	noticed <-chan struct{}, paused func(context.Context) bool) bool {
	spanName, opts := tracing.Named("urdr.backoff", kind, name, true)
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

// Await waits until the named projection/view has passed every (shard, seq)
// encoded in token. Returns stopped's error if any shard stopped, or
// store.ErrUnknownPosition if token references a seq beyond its shard head.
func (e *Engine) Await(ctx context.Context, name string, token string, stopped func() error) (err error) {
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

	spanName, opts := tracing.Named("urdr.await", tracing.KindProjection, name, false)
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
		if err := stopped(); err != nil {
			return err
		}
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
func (e *Engine) Tail(ctx context.Context, cursor store.Cursor, shards []int16, send func(store.Record, store.Cursor) error) error {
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
	var timeout <-chan time.Time
	if !w.e.listening.Load() {
		t := time.NewTimer(pollInterval)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-woken:
	case <-timeout:
	}
	return true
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
	next    store.Cursor
	err     error
}

func tailKey(cursor store.Cursor, shards []int16) string {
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

func (s *sharedReads) read(ctx context.Context, e *Engine, cursor store.Cursor, shards []int16, gen uint64) ([]store.Record, store.Cursor, error) {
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
