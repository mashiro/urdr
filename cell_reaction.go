package urdr

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

func (c *cause) readSteps(ctx context.Context) ([]store.Step, error) {
	var steps []store.Step
	prefix := cellstate.StepPrefix(c.reactor, c.eventRecord.Position())
	err := cellstate.Walk(ctx, c.app.cell, int(c.eventRecord.Shard), prefix, func(e *v.StateEntry) error {
		var st store.Step
		if err := cellstate.Decode(e, &st); err != nil {
			return err
		}
		steps = append(steps, st)
		return nil
	})
	return steps, err
}

func (c *cause) recordCellStep(ctx context.Context, st store.Step) (store.Step, error) {
	cell := c.app.cell
	j := int(c.eventRecord.Shard)
	key := cellstate.StepPrefix(c.reactor, c.eventRecord.Position()) + cellstate.Component(st.Name)
	for {
		err := cellstate.Apply(ctx, cell, j, cellstate.Put(key, st, 0))
		if connect.CodeOf(err) != connect.CodeAborted {
			return st, err
		}
		var first store.Step
		n, err := cellstate.Get(ctx, cell, j, key, &first)
		if err != nil || n != 0 {
			return first, err
		}
	}
}

// recoverRetries finishes cleanup interrupted after Ack or a successful
// manual retry. An unacknowledged retry still suppresses redelivery.
func (r *Reactor) recoverRetries(ctx context.Context, j int) error {
	c := r.app.cell
	return cellstate.Walk(ctx, c, j, cellstate.SkipKey(r.name, ""), func(e *v.StateEntry) error {
		var sk cellstate.SkipRecord
		if err := cellstate.Decode(e, &sk); err != nil {
			return err
		}
		if !sk.Retried {
			return nil
		}
		ack, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: r.name, Token: sk.Position}.Build())
		if err != nil || !ack.GetPassed() {
			return err
		}
		err = cellstate.Apply(ctx, c, j, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
		if connect.CodeOf(err) == connect.CodeAborted {
			return nil
		}
		return err
	})
}

// recoverSteps finishes cleanup interrupted between a successful Ack and
// ForgetSteps. Check progress before reading the skip marker. A skipped
// event can still need its steps for an operator retry after Ack.
func (r *Reactor) recoverSteps(ctx context.Context) error {
	cell := r.app.cell
	for j := range cell.Shards() {
		err := cellstate.Walk(ctx, cell, j, cellstate.StepRoot(r.name), func(e *v.StateEntry) error {
			pos := cellstate.StepPosition(e.GetKey())
			ack, err := cell.Passed(ctx, v.PassedRequest_builder{Subscriber: r.name, Token: pos}.Build())
			if err != nil || !ack.GetPassed() {
				return err
			}
			n, err := cellstate.Get(ctx, cell, j, cellstate.SkipKey(r.name, pos), nil)
			if err != nil || n != 0 {
				return err
			}
			err = cellstate.Apply(ctx, cell, j, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
			if connect.CodeOf(err) == connect.CodeAborted {
				// Another worker already cleaned this version.
				return nil
			}
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *Reactor) applyCell(ctx context.Context, rec store.Record) (*cause, error) {
	c, err := r.react(ctx, rec, nil, nil)
	if err != nil {
		return nil, err
	}
	for _, change := range c.timers {
		if err := cellstate.ChangeTimer(ctx, r.app.cell, change.Timer, rec.Position(), change.StoredAt, change.Schedule); err != nil {
			c.keep(ctx)
			return nil, err
		}
	}
	return c, nil
}

// cellBatch tracks one grant and its durable failure and skip markers.
type cellBatch struct {
	r          *Reactor
	cell       Cell
	shard      int
	failure    cellstate.Failure
	version    int64
	generation uint64
	paused     bool
	conflict   bool
	cutoff     time.Time
	halfway    time.Time
	forget     []cellCleanup
}

type cellCleanup struct {
	position string
	skipped  bool
}

type cellProgress struct {
	through string
	retry   bool
	forget  []cellCleanup
}

// prefix includes intervening skips and only cleans up acknowledged work.
func (b *cellBatch) prefix(records []store.Record, pending store.Record) cellProgress {
	var done cellProgress
	for _, rec := range records {
		if rec.Position() == pending.Position() {
			break
		}
		done.through = rec.Position()
		for _, step := range b.forget {
			if step.position == done.through {
				done.forget = append(done.forget, step)
			}
		}
	}
	return done
}

func (r *Reactor) deliverCell(ctx context.Context, records []store.Record, delivery *v.PullDeliveryResponse) (cellProgress, error) {
	w := workerShard{records[0].Source, records[0].Shard}
	b := cellBatch{r: r, cell: r.app.cell, shard: int(w.shard)}
	budget := remoteGrantMaxDuration
	if age := delivery.GetGrant().GetMaxAgeMillis(); age > 0 && age < budget.Milliseconds() {
		budget = time.Duration(age) * time.Millisecond
	}
	start := time.Now()
	b.halfway = start.Add(budget / 2)
	b.cutoff = start.Add(budget - min(5*time.Second, budget/5))
	for attempt := 1; ctx.Err() == nil; attempt++ {
		b.forget = nil
		b.conflict = false
		active, err := b.active(ctx, records, delivery)
		// Retries can cross a pause, a new generation or an operator skip.
		delivery = nil
		if err != nil {
			return cellProgress{}, err
		}
		if b.paused {
			r.setErr(w, nil)
			if !remoteRetry(ctx, attempt) {
				return cellProgress{}, ctx.Err()
			}
			continue
		}
		n, err := b.run(ctx, active)
		if ctx.Err() != nil {
			return cellProgress{}, ctx.Err()
		}
		if err == nil && b.resolvedFailure(active, n) {
			clearErr := b.update(ctx, cellstate.Delete(cellstate.Failing(r.name), b.version))
			b.conflict = connect.CodeOf(clearErr) == connect.CodeAborted
			if clearErr != nil && !b.conflict {
				return cellProgress{}, clearErr
			}
		}
		// A pause may invalidate a failure write, but the existing grant
		// still authorizes acknowledgement of its completed prefix.
		if n < len(active) {
			if prefix := b.prefix(records, active[n]); prefix.through != "" {
				if !b.conflict {
					prefix.retry = err != nil
					r.setErr(w, err)
				}
				return prefix, nil
			}
		}
		if b.conflict {
			continue
		}
		if err == nil {
			r.setErr(w, nil)
			return cellProgress{forget: b.forget}, nil
		}
		r.setErr(w, err)
		if !engine.Sleep(ctx, 100*time.Millisecond<<min(5, attempt-1)) {
			return cellProgress{}, ctx.Err()
		}
	}
	return cellProgress{}, ctx.Err()
}

// resolvedFailure leaves failures in the unfinished suffix alone when a
// time limit splits the grant immediately after a successful retry.
func (b *cellBatch) resolvedFailure(active []store.Record, completed int) bool {
	if b.failure.Position == "" {
		return false
	}
	return completed == len(active) || slices.ContainsFunc(active[:completed], func(rec store.Record) bool {
		return rec.Position() == b.failure.Position
	})
}

func (b *cellBatch) active(ctx context.Context, records []store.Record, delivery *v.PullDeliveryResponse) ([]store.Record, error) {
	if delivery != nil {
		b.generation = delivery.GetGeneration()
		if err := b.readFailure(delivery.GetFailure()); err != nil {
			return nil, err
		}
		skipped := delivery.GetSkipped()
		if len(skipped) == 0 {
			return records, nil
		}
		active := make([]store.Record, 0, len(records))
		for i, rec := range records {
			if len(skipped) > 0 && skipped[0] == uint32(i) {
				b.forget = append(b.forget, cellCleanup{position: rec.Position(), skipped: true})
				skipped = skipped[1:]
			} else {
				active = append(active, rec)
			}
		}
		if len(skipped) != 0 {
			return nil, connect.NewError(connect.CodeDataLoss, "invalid skip indexes")
		}
		return active, nil
	}

	keys := make([]string, 1, len(records)+1)
	keys[0] = cellstate.Failing(b.r.name)
	for _, rec := range records {
		keys = append(keys, cellstate.SkipKey(b.r.name, rec.Position()))
	}
	res, err := b.cell.GetState(ctx, v.GetStateRequest_builder{Shard: int32(b.shard), Keys: keys, Subscriber: b.r.name}.Build())
	if err != nil {
		return nil, err
	}
	entries := res.GetEntries()
	if len(entries) != len(keys) {
		return nil, connect.NewError(connect.CodeDataLoss, "incomplete grant state")
	}
	if res.GetHandlerVersion() != b.r.version {
		return nil, cellstate.Superseded()
	}
	b.generation = res.GetGeneration()
	b.paused = res.GetPaused()
	if err := b.readFailure(entries[0]); err != nil {
		return nil, err
	}
	active := make([]store.Record, 0, len(records))
	for i, rec := range records {
		if entries[i+1].GetVersion() == 0 {
			active = append(active, rec)
		} else {
			b.forget = append(b.forget, cellCleanup{position: rec.Position(), skipped: true})
		}
	}
	return active, nil
}

func (b *cellBatch) readFailure(e *v.StateEntry) error {
	b.version = int64(e.GetVersion())
	b.failure = cellstate.Failure{}
	if b.version != 0 {
		if err := cellstate.Decode(e, &b.failure); err != nil {
			return err
		}
		if b.failure.Generation != b.generation {
			b.failure = cellstate.Failure{}
		}
	}
	return nil
}

func (b *cellBatch) run(ctx context.Context, records []store.Record) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}
	start := 0
	if b.r.relay != nil || b.r.batch != nil {
		n, err := b.r.runRemoteBatch(ctx, records)
		if err == nil || ctx.Err() != nil || n < 0 || n >= len(records) {
			return len(records), err
		}
		if b.r.giveUpAfter == 0 && !errors.As(err, new(skipError)) {
			return n, b.failed(ctx, records[n], err)
		}
		start = n
	}
	// Give the first event the full lease. Once a prefix can be acknowledged,
	// leave time to commit it even when the next handler blocks.
	work := ctx
	for i := start; i < len(records); i++ {
		// A long call can ignore cancellation even after many quick calls.
		// Leave at least half the budget for each additional event.
		if i > 0 && !time.Now().Before(b.halfway) {
			return i, nil
		}
		if i == max(start, 1) {
			var cancel context.CancelFunc
			work, cancel = context.WithDeadline(ctx, b.cutoff)
			defer cancel()
		}
		if work.Err() != nil {
			return i, ctx.Err()
		}
		rec := records[i]
		if len(b.r.handlers[rec.Stream.Type]) == 0 {
			continue
		}
		c, err := b.r.applyCell(work, rec)
		if err != nil {
			if work.Err() != nil {
				return i, ctx.Err()
			}
			if err := b.failed(ctx, rec, err); err != nil {
				return i, err
			}
			continue
		}
		if c.skipped != "" {
			if err := b.skip(ctx, rec.Position(), c.skipped); err != nil {
				return i, err
			}
		} else if c.stepped() {
			b.forget = append(b.forget, cellCleanup{position: rec.Position()})
		}
	}
	return len(records), nil
}

func (b *cellBatch) update(ctx context.Context, changes ...*v.StateChange) error {
	_, err := b.cell.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(b.shard), Subscriber: b.r.name, Generation: &b.generation, Changes: changes}.Build())
	return err
}

func (b *cellBatch) failed(ctx context.Context, rec store.Record, cause error) error {
	now := time.Now().UTC()
	pos := rec.Position()

	ctx, end := b.r.app.telemetry.start(ctx, "urdr.report "+b.r.name, positionAttr(rec.Position()))
	if b.failure.Position != pos {
		b.failure = cellstate.Failure{Position: pos, Since: now, Generation: b.generation}
	}
	b.failure.Error = cause.Error()
	b.failure.UpdatedAt = now
	if d := b.r.giveUpAfter; d > 0 && now.Sub(b.failure.Since) >= d {
		err := b.skip(ctx, pos, cause.Error(), cellstate.Instant(b.shard, store.RequestSkipFailed, b.r.name, pos, giveUpActor))
		end(err)
		return err
	}
	err := b.update(ctx, cellstate.Put(cellstate.Failing(b.r.name), b.failure, b.version))
	if connect.CodeOf(err) == connect.CodeAborted {
		b.conflict = true
		end(nil)
	} else {
		end(err)
	}
	if err != nil {
		return err
	}
	return cause
}

func (b *cellBatch) skip(ctx context.Context, pos, message string, audit ...*v.StateChange) error {
	sk := cellstate.Skipped{Position: pos, Error: message, RecordedAt: time.Now().UTC()}
	changes := append(audit, cellstate.Put(cellstate.SkipKey(b.r.name, pos), sk, 0))
	clear := b.version != 0 && b.failure.Position == pos
	if clear {
		changes = append(changes, cellstate.Delete(cellstate.Failing(b.r.name), b.version))
	}
	// An explicit Skip completes work already granted, even if paused, but
	// not after a handover: the newer handlers may take the event.
	var err error
	if !clear && len(audit) == 0 {
		err = cellstate.ApplyAt(ctx, b.cell, b.shard, b.r.name, b.r.version, changes...)
	} else {
		err = b.update(ctx, changes...)
	}
	if err != nil {
		b.conflict = connect.CodeOf(err) == connect.CodeAborted
		return err
	}
	b.forget = append(b.forget, cellCleanup{position: pos, skipped: true})
	if clear {
		b.version = 0
		b.failure = cellstate.Failure{}
	}
	return nil
}

func (r *Reactor) skipCell(ctx context.Context, pos string) error {
	cell := r.app.cell
	ps, err := cell.SubscriberProgress(ctx, []string{r.name})
	if err != nil {
		return err
	}
	if len(ps) != 1 || ps[0].Paused {
		return connect.NewError(connect.CodeFailedPrecondition, "subscriber is paused")
	}
	_, err = cellstate.SkipFailed(ctx, cell, r.name, pos, ActorFrom(ctx))
	return err
}

func (r *Reactor) retryCell(ctx context.Context, pos string) error {
	cell := r.app.cell
	err := cellstate.Retry(ctx, cell, r.name, r.version, pos, func(ctx context.Context) error {
		raw, err := cell.ReadEvent(ctx, v.ReadEventRequest_builder{Position: pos}.Build())
		if connect.CodeOf(err) == connect.CodeNotFound {
			// Deletion left no event to retry. Complete the skip instead.
			return nil
		}
		if err != nil {
			return err
		}
		rec, err := celltail.Decode(raw.GetRecord())
		if err != nil {
			return err
		}
		c, err := r.applyCell(ctx, rec)
		if err != nil {
			return retryFailed(err)
		}
		if c.skipped != "" {
			return connect.NewError(connect.CodeFailedPrecondition, c.skipped)
		}
		return nil
	})
	if err != nil {
		return err
	}
	ack, err := cell.Passed(ctx, v.PassedRequest_builder{Subscriber: r.name, Token: pos}.Build())
	if err != nil || !ack.GetPassed() {
		return err
	}
	return cellstate.ForgetRetry(ctx, cell, r.name, pos)
}

func (a *App) runCellTimers(ctx context.Context) {
	cell := a.cell
	poller := NewID()
	observed := make([]int, cell.Shards())
	defer func() {
		for _, n := range observed {
			a.overdue.Add(-int64(n))
		}
	}()
	for ctx.Err() == nil {
		for j := range cell.Shards() {
			err := cellstate.FireDue(ctx, cell, j, poller, func(n int) {
				if prior := observed[j]; prior != n {
					observed[j] = n
					a.overdue.Add(int64(n - prior))
				}
			}, func(sc store.Scheduled) bool { return a.engine.RunScheduled(ctx, sc) })
			if err != nil {
				if !errors.Is(err, context.Canceled) && ctx.Err() == nil {
					slog.WarnContext(ctx, "urdr: processing cell timers", "err", err)
				}
				break
			}
		}
		if !engine.Sleep(ctx, 250*time.Millisecond) {
			return
		}
	}
}

func (a *App) runCellRequests(ctx context.Context, c *runConfig) {
	workers := make(map[string]*Reactor)
	for _, r := range a.reactors {
		if c.runs(r.asFollower()) {
			workers[r.name] = r
		}
	}
	if len(workers) == 0 {
		return
	}
	cell := a.cell
	accept := func(name string) bool {
		r := workers[name]
		return r != nil && !r.superseded.Load()
	}
	for ctx.Err() == nil {
		for j := range cell.Shards() {
			op, n, err := cellstate.Claim(ctx, cell, j, accept)
			if err == nil && n != 0 {
				err = op.Execute(ctx, cell, n, func(run context.Context) error { return retried(workers[op.Name].retryCell(run, op.Position)) })
			}
			if err != nil && connect.CodeOf(err) != connect.CodeAborted && ctx.Err() == nil {
				slog.WarnContext(ctx, "urdr: processing operator requests", "err", err)
				break
			}
		}
		if !engine.Sleep(ctx, 250*time.Millisecond) {
			return
		}
	}
}
