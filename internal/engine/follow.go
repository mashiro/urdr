package engine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// heldDelay bounds how long a follower waits before checking again for
// events held back by an older transaction, whose commit may not be
// announced (it may be in another database).
const heldDelay = 500 * time.Millisecond

// pollInterval bounds how long a follower waits between checks while this
// process is not listening for notifications (Run is not running here).
const pollInterval = 100 * time.Millisecond

// Retries of a failing reaction wait from minRetry, doubling up to
// maxRetry.
const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

// ApplyError is a projection or reactor failing on the event at Index in
// its batch, as opposed to the database failing.
type ApplyError struct {
	Index int
	// Run is how many records from Index the failing handler applied at
	// once (OnBatch's), when more than one: the event it failed on is
	// one of them.
	Run int
	// Position is the failing event's, or the run's first.
	Position uint64
	Err      error
}

func (e ApplyError) Error() string { return e.Err.Error() }
func (e ApplyError) Unwrap() error { return e.Err }

// Project runs a background projection until ctx ends or it fails on an
// event: then it applies the events before that one and calls stop with
// the event's position. A failure that is the database's for a while
// (Store.IsTransient), or that the handler says is temporary
// (Unavailable), is retried with backoff instead, after the events before
// it are applied; setErr is given the error being retried and its event's
// position, then nil. With versioned, apply is passed the version of the
// projection's tables the database holds (store.AdvanceFunc).
func (e *Engine) Project(ctx context.Context, name string, versioned bool, apply store.Apply, stop, setErr func(uint64, error)) {
	var backoff time.Duration
	step := func(ctx context.Context) (bool, bool, error) {
		n, held, err := e.advance(ctx, name, BatchSize, versioned, apply)
		return n == BatchSize, held, err
	}
	e.follow(ctx, name, step, func(ae ApplyError) bool {
		// The batch rolled back; apply the events before the failing one,
		// so that it is the next one (which SkipFailed skips).
		if ae.Index > 0 {
			if _, _, err := e.advance(ctx, name, ae.Index, versioned, apply); err != nil && ctx.Err() == nil && !e.Store.IsTransient(err) {
				slog.WarnContext(ctx, "urdr: applying the events before a failing one failed", "projection", name, "err", err)
			}
		}
		retried := func(ae ApplyError) bool {
			return e.Store.IsTransient(ae.Err) || connect.CodeOf(ae.Err) == connect.CodeUnavailable
		}
		if ae.Run > 1 && !retried(ae) {
			// A run failed: apply its events one at a time, so that the
			// projection stops on the one it fails on.
			one, found := ApplyError{}, false
			for range ae.Run {
				_, _, err := e.advance(ctx, name, 1, versioned, apply)
				if ctx.Err() != nil {
					return false
				}
				if found = errors.As(err, &one); found {
					break
				}
				if err != nil {
					// The database failing, which the run may fail on
					// again before reaching it: wait as follow does.
					slog.WarnContext(ctx, "urdr: applying a failing run's events one at a time failed; retrying", "projection", name, "err", err)
					return Sleep(ctx, retryDelay)
				}
			}
			if !found {
				// Applied one at a time: go on.
				return true
			}
			ae = one
		}
		if retried(ae) {
			setErr(ae.Position, ae.Err)
			backoff = min(max(backoff*2, minRetry), maxRetry)
			slog.WarnContext(ctx, "urdr: a projection failed for a while; retrying", "projection", name, "in", backoff, "err", ae.Err)
			return e.backOff(ctx, name, tracing.KindProjection, ae.Position, backoff, nil, nil)
		}
		slog.ErrorContext(ctx, "urdr: a projection stopped on an event it cannot apply", "projection", name, "err", ae.Err)
		stop(ae.Position, ae.Err)
		e.advanced.broadcast()
		return false
	}, func() {
		backoff = 0
		setErr(0, nil)
	}, nil)
}

// advance is Store.Advance for a projection this process runs, keeping
// the round for the queries that wait for the projection here (Await).
func (e *Engine) advance(ctx context.Context, name string, limit int, versioned bool, apply store.Apply) (n int, held bool, err error) {
	var r *round
	recorded := false
	defer func() {
		// Ended when apply panics too, since queries wait for it.
		if r != nil {
			r.end(recorded)
		}
	}()
	begin := func(records []store.Record) {
		if r != nil {
			r.end(false)
		}
		r = e.rounds.begin(name, records)
	}
	var wrapped store.Apply
	if apply.Queue != nil {
		wrapped.Queue = func(ctx context.Context, records []store.Record, version *store.ProjectionVersion) ([]store.Statement, error) {
			begin(records)
			return apply.Queue(ctx, records, version)
		}
	}
	if apply.Tx != nil {
		wrapped.Tx = func(ctx context.Context, tx *sql.Tx, records []store.Record, version *store.ProjectionVersion) error {
			if apply.Queue == nil {
				begin(records)
			}
			return apply.Tx(ctx, tx, records, version)
		}
	}
	n, held, err = e.Store.Advance(ctx, name, limit, versioned, wrapped)
	recorded = err == nil && n > 0
	return n, held, err
}

// rounds holds, for each projection this process advances, its round in
// progress, or else its last one.
type rounds struct {
	mu sync.Mutex
	m  map[string]*round
}

// round is a round of a projection in this process, from when its events
// are passed to their handlers.
type round struct {
	// positions are the positions of the events it read, in order.
	positions []uint64
	// done is closed once the round ended; recorded then tells whether
	// its transaction committed, with the projection past its events.
	done     chan struct{}
	recorded bool
}

// begin makes the round that read the records the projection's.
func (rs *rounds) begin(name string, records []store.Record) *round {
	r := &round{positions: make([]uint64, len(records)), done: make(chan struct{})}
	for i, rec := range records {
		r.positions[i] = rec.Position
	}
	// Read in the log's order, which is not always the positions'.
	slices.Sort(r.positions)
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.m == nil {
		rs.m = map[string]*round{}
	}
	rs.m[name] = r
	return r
}

// of returns the projection's round in progress, or else its last one,
// or nil.
func (rs *rounds) of(name string) *round {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.m[name]
}

// end ends the round.
func (r *round) end(recorded bool) {
	r.recorded = recorded
	close(r.done)
}

// ended reports whether the round has ended.
func (r *round) ended() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// passes waits for the round to end if it read the event at the position,
// and reports whether it did and recorded it: the projection has then
// passed the event. It reports false if ctx ends first.
func (r *round) passes(ctx context.Context, position uint64) bool {
	if _, ok := slices.BinarySearch(r.positions, position); !ok {
		return false
	}
	select {
	case <-r.done:
		return r.recorded
	case <-ctx.Done():
		return false
	}
}

// React runs the partition of a reactor that records its position under
// name until ctx ends, reading limit events at a time: react is done with
// some of them (a side effect cannot roll back with a failing batch, so
// the reactions before a failing one are recorded as done), and a failing
// reaction is retried with backoff. setErr is given the error being
// retried and its event's position, then nil; given an error, it reports
// whether it found the reactor paused as it recorded the failure
// (Store.ReportFailure).
//
// While the reactor is paused (Store.Pause) it reads nothing, with no
// error, and waits to be resumed. A reaction that fails as the reactor is
// paused is not waited after when setErr finds the pause: it is tried
// again once the reactor is resumed. setErr does not find it when it did
// not record the failure again (it records one on the same event only
// every so often): that failure is logged and waited after as any other,
// until a notice of the pause ends the wait (backOff) and the next round
// finds the reactor paused.
func (e *Engine) React(ctx context.Context, reactor, name string, limit int, react store.ReactFunc, setErr func(uint64, error) (paused bool)) {
	var backoff time.Duration
	// paused is whether the last round, or the report of its failure,
	// found the reactor paused.
	paused := false
	// noticed is closed by what announces a pause (coord.NoticeResumed)
	// once one came since the last round began.
	var noticed <-chan struct{}
	step := func(ctx context.Context) (bool, bool, error) {
		noticed = e.Resumed()
		read, done, held, p, err := e.Store.React(ctx, reactor, name, limit, react)
		paused = p
		return read == limit || done < read, held, err
	}
	e.follow(ctx, name, step, func(ae ApplyError) bool {
		// A round tells of a pause when it recorded a position, and the
		// report of the failure when it did not: the next round then
		// finds the reactor paused, and waits for the resume.
		if paused || setErr(ae.Position, ae.Err) {
			paused = true
			return true
		}
		backoff = min(max(backoff*2, minRetry), maxRetry)
		slog.WarnContext(ctx, "urdr: a reaction failed; retrying", "reactor", name, "in", backoff, "err", ae.Err)
		return e.backOff(ctx, name, tracing.KindReactor, ae.Position, backoff, noticed, func(ctx context.Context) bool {
			names, err := e.Store.Paused(ctx)
			return err == nil && slices.Contains(names, reactor)
		})
	}, func() {
		backoff = 0
		setErr(0, nil)
	}, func() bool { return paused })
}

// backOff waits for d before the named projection or reactor partition
// tries the event at the position again, or until it has passed the event
// (it was skipped) or, with paused, its reactor is paused, reporting false
// if ctx ends first. A notice (coord.NoticeResumed, or any change on a
// store that cannot tell which) only makes it check: while it has not
// passed the event, and is not paused, it keeps waiting. Whether the
// reactor is paused is asked only after a notice, which a pause is
// announced by: one that came while it waits, or that closed noticed
// before, as the reaction that failed ran (the failure was then not
// recorded again, or the database would have told). The wait and its
// checks are in a span, "urdr.backoff <name>", a trace of its own.
func (e *Engine) backOff(ctx context.Context, name string, kind tracing.Kind, position uint64, d time.Duration,
	noticed <-chan struct{}, paused func(context.Context) bool) bool {
	spanName, opts := tracing.Named("urdr.backoff", kind, name, true)
	ctx, span := e.Tracer.Start(ctx, spanName, opts...)
	defer span.End()
	if span.IsRecording() {
		span.SetAttributes(attribute.Int64("urdr.position", int64(position)), attribute.Float64("urdr.backoff", d.Seconds()))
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
		if passed, err := e.Store.Reached(ctx, name, position); err == nil && passed {
			return true
		}
		// A notice may be of a pause: the reactor then tries again, and
		// finds that it is paused.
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

// follow advances the named projection or reactor with step until ctx
// ends; step reports whether there may be more to read at once. When it
// fails on an event, failed decides whether to keep going; ok is called
// after each success. After a step that leaves paused reporting true (a
// reactor's; nil for a projection) it waits for what announces a resume
// (coord.NoticeResumed) instead of for events, or, with nothing to
// announce it, looks again every pollInterval. The ctx of a step that a
// notice woke carries the notice, for its round's span to name
// (tracing.WithNotice): the first one that came since the step before
// began. A step that runs for another reason (the one before had more to
// read, or failed) carries none, and so does one the clock woke, unless a
// notice came as it did.
func (e *Engine) follow(ctx context.Context, name string, step func(context.Context) (more, held bool, err error),
	failed func(ApplyError) bool, ok func(), paused func() bool) {
	w := waiter{e: e}
	sctx := ctx
	for {
		woken, _ := e.wake.waitGen()
		resumed := e.resumed.wait()
		more, held, err := step(sctx)
		sctx = ctx
		if ctx.Err() != nil {
			return
		}
		if ae := (ApplyError{}); errors.As(err, &ae) {
			if !failed(ae) {
				return
			}
			continue
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: advancing failed; retrying", "name", name, "err", err)
			if !Sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		ok()
		if paused != nil && paused() {
			// Nothing is read until it is resumed, however many events
			// are appended meanwhile.
			if !w.resume(ctx, resumed) {
				return
			}
			continue
		}
		if more {
			continue
		}
		if !w.wait(ctx, woken.done, held) {
			return
		}
		if n, at, ok := woken.told(); ok {
			sctx = tracing.WithNotice(ctx, n, at)
		}
	}
}

// Await waits until the named projection has passed the event at the
// position. It returns stopped's error if the projection stops, and
// store.ErrUnknownPosition when no event has the position. The wait is in
// a span, "urdr.await <name>", around the looks at the projection's
// position and the waits between them, with an event, "urdr.notified",
// for each wait a notice ended: the first notice of that wait. Every AwaitQuery comes through
// here, so the span's name and options are made once for the projection
// and the rest is set only on a span that records: without an SDK the
// span costs what the API's no-op does.
//
// When a round of the projection in this process reads the event while
// Await waits, Await waits for that round to end instead of looking at
// the database again: the round recording its events is the projection
// passing them. A round that ends without recording them tells nothing,
// and Await looks at the database as before. What other processes'
// rounds pass, the looks find.
func (e *Engine) Await(ctx context.Context, name string, position uint64, stopped func() error) (err error) {
	// A round that ended before the wait began says nothing of where the
	// projection is now: it may have been rebuilt since. It is read before
	// the span starts, so that a round that ends once the span shows is
	// one the wait learns from.
	before := e.rounds.of(name)
	if before != nil && !before.ended() {
		before = nil
	}
	spanName, opts := tracing.Named("urdr.await", tracing.KindProjection, name, false)
	ctx, span := e.Tracer.Start(ctx, spanName, opts...)
	polls, here := 0, false
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Int64("urdr.position", int64(position)), attribute.Int("urdr.polls", polls))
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
		if r := e.rounds.of(name); r != nil && r != before {
			if r.passes(ctx, position) {
				here = true
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		polls++
		reached, err := e.Store.Reached(ctx, name, position)
		if err != nil || reached {
			return err
		}
		// Events this projection waits on may be held back too.
		if !w.wait(ctx, woken.done, true) {
			return ctx.Err()
		}
		if n, at, ok := woken.told(); ok {
			tracing.Notified(span, n, at, time.Time{})
		}
	}
}

// Tail sends every event after the position, then each new one, until ctx
// ends or send fails. It returns store.ErrUnknownPosition when no event has
// the position.
//
// The Tails at the same position, as subscribers following new events
// are, share one read of what follows it.
func (e *Engine) Tail(ctx context.Context, after uint64, send func(store.Record) error) error {
	w := waiter{e: e}
	for {
		woken, gen := e.wake.waitGen()
		records, held, err := e.tails.read(ctx, e, after, gen)
		if err != nil {
			return err
		}
		for _, r := range records {
			after = r.Position
			if err := send(r); err != nil {
				return err
			}
		}
		if len(records) == BatchSize {
			continue
		}
		if !w.wait(ctx, woken.done, held) {
			return ctx.Err()
		}
	}
}

// waiter waits for events to read: a notification, a recheck while events
// are held back, or a poll while not listening.
type waiter struct {
	e    *Engine
	held time.Duration
}

// wait waits until woken or a recheck is due, reporting false if ctx ends.
func (w *waiter) wait(ctx context.Context, woken <-chan struct{}, held bool) bool {
	d := time.Duration(-1)
	if held {
		w.held = min(max(w.held*2, time.Millisecond), heldDelay)
		d = w.held
	} else {
		w.held = 0
	}
	if !w.e.listening.Load() && (d < 0 || d > pollInterval) {
		d = pollInterval
	}
	var timeout <-chan time.Time
	if d >= 0 {
		t := time.NewTimer(d)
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

// resume waits until resumed is closed, by what announces that a paused
// reactor may have been resumed, or until a recheck is due while this
// process is not listening, reporting false if ctx ends.
func (w *waiter) resume(ctx context.Context, resumed <-chan struct{}) bool {
	w.held = 0
	var timeout <-chan time.Time
	if !w.e.listening.Load() {
		t := time.NewTimer(pollInterval)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-resumed:
	case <-timeout:
	}
	return true
}

// sharedReads shares the reads of events after a position between the
// Tails reading after it at the same time.
type sharedReads struct {
	mu    sync.Mutex
	reads map[uint64]*sharedRead
}

// sharedRead is a read of the events after a position, begun after gen
// broadcasts of appended events: it has every event a Tail woken by those
// can expect.
type sharedRead struct {
	gen uint64
	// joined counts the Tails waiting for it besides the one reading.
	joined  int
	done    chan struct{}
	records []store.Record
	held    bool
	err     error
}

// read reads up to BatchSize events after the position for a Tail that has
// seen gen broadcasts, joining a read under way that began after them.
// The records are shared: the caller must not change them.
func (s *sharedReads) read(ctx context.Context, e *Engine, after, gen uint64) ([]store.Record, bool, error) {
	for {
		s.mu.Lock()
		r, ok := s.reads[after]
		if !ok || r.gen < gen {
			break
		}
		r.joined++
		s.mu.Unlock()
		select {
		case <-r.done:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
		// The Tail that read it ended meanwhile: read again.
		if _, ended := ContextCode(r.err); ended && ctx.Err() == nil {
			continue
		}
		return r.records, r.held, r.err
	}
	// Begun after the caller's broadcasts: the generation is read after
	// them, and before the read.
	r := &sharedRead{gen: e.wake.generation(), done: make(chan struct{})}
	if s.reads == nil {
		s.reads = map[uint64]*sharedRead{}
	}
	s.reads[after] = r
	s.mu.Unlock()
	r.records, r.held, r.err = e.Store.ReadAfter(ctx, after, BatchSize)
	s.mu.Lock()
	if s.reads[after] == r {
		delete(s.reads, after)
	}
	s.mu.Unlock()
	close(r.done)
	return r.records, r.held, r.err
}
