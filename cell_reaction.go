package urdr

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

func (c *cause) readSteps(ctx context.Context) ([]store.Step, error) {
	if c.app.remote == nil {
		return c.db.Steps(ctx, c.reactor, c.key)
	}
	var steps []store.Step
	prefix := cellstate.StepPrefix(c.reactor, c.eventRecord.Position())
	err := cellstate.Walk(ctx, c.app.remote.cell, int(c.eventRecord.Shard), prefix, func(e *v.StateEntry) error {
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
	cell := c.app.remote.cell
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

func (r *Reactor) applyCell(ctx context.Context, rec store.Record) (*cause, error) {
	c, err := r.react(ctx, nil, rec, nil, nil)
	if err != nil {
		return nil, err
	}
	for _, change := range c.timers {
		if err := cellstate.ChangeTimer(ctx, r.app.remote.cell, change.Timer, rec.Position(), change.StoredAt, change.Schedule); err != nil {
			c.keep(ctx)
			return nil, err
		}
	}
	return c, nil
}

// cellBatch retains one shard grant until the entire batch succeeds.
// Retries begin at the first event. A skip mark suppresses only its event.
type cellBatch struct {
	r          *Reactor
	cell       Cell
	shard      int
	failure    cellstate.Failure
	version    int64
	generation uint64
	paused     bool
	forget     []cellCleanup
}

type cellCleanup struct {
	position string
	skipped  bool
}

func (r *Reactor) deliverCell(ctx context.Context, records []store.Record) ([]cellCleanup, error) {
	w := workerShard{records[0].Source, records[0].Shard}
	b := cellBatch{r: r, cell: r.app.remote.cell, shard: int(w.shard)}
	for attempt := 1; ctx.Err() == nil; attempt++ {
		b.forget = nil
		active, err := b.active(ctx, records)
		if err != nil {
			return nil, err
		}
		if b.paused {
			r.setErr(w, nil)
			if !remoteRetry(ctx, attempt) {
				return nil, ctx.Err()
			}
			continue
		}
		err = b.run(ctx, active)
		if err == nil {
			if b.failure.Position != "" {
				err = b.update(ctx, cellstate.Delete(cellstate.Failing(r.name), b.version))
				if connect.CodeOf(err) == connect.CodeAborted {
					continue
				}
				if err != nil {
					return nil, err
				}
			}
			r.setErr(w, nil)
			return b.forget, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		r.setErr(w, err)
		if !remoteRetry(ctx, attempt) {
			return nil, ctx.Err()
		}
	}
	return nil, ctx.Err()
}

func (b *cellBatch) active(ctx context.Context, records []store.Record) ([]store.Record, error) {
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
	b.generation = res.GetGeneration()
	b.paused = res.GetPaused()
	b.version = int64(entries[0].GetVersion())
	b.failure = cellstate.Failure{}
	if b.version != 0 {
		if err := cellstate.Decode(entries[0], &b.failure); err != nil {
			return nil, err
		}
	}
	if b.failure.Generation != b.generation {
		b.failure = cellstate.Failure{}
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

func (b *cellBatch) run(ctx context.Context, records []store.Record) error {
	if len(records) == 0 {
		return nil
	}
	if b.r.relay != nil || b.r.batch != nil {
		n, err := b.r.runRemoteBatch(ctx, records)
		if err == nil || ctx.Err() != nil || n < 0 || n >= len(records) {
			return err
		}
		if b.r.giveUpAfter == 0 && !errors.As(err, new(skipError)) {
			return b.failed(ctx, records[n], err)
		}
		// Only per-event policies require isolating a failing delivery.
	}
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(b.r.handlers[rec.Stream.Type]) == 0 {
			continue
		}
		c, err := b.r.applyCell(ctx, rec)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := b.failed(ctx, rec, err); err != nil {
				return err
			}
			continue
		}
		if c.skipped != "" {
			if err := b.skip(ctx, rec.Position(), c.skipped); err != nil {
				return err
			}
		} else if c.stepped() {
			b.forget = append(b.forget, cellCleanup{position: rec.Position()})
		}
	}
	return nil
}

func (b *cellBatch) update(ctx context.Context, changes ...*v.StateChange) error {
	_, err := b.cell.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(b.shard), Subscriber: b.r.name, Generation: b.generation, Changes: changes}.Build())
	return err
}

func (b *cellBatch) failed(ctx context.Context, rec store.Record, cause error) error {
	now := time.Now().UTC()
	pos := rec.Position()
	if b.failure.Position != pos {
		b.failure = cellstate.Failure{Position: pos, Since: now, Generation: b.generation}
	}
	b.failure.Error = cause.Error()
	b.failure.UpdatedAt = now
	if d := b.r.giveUpAfter; d > 0 && now.Sub(b.failure.Since) >= d {
		return b.skip(ctx, pos, cause.Error())
	}
	if err := b.update(ctx, cellstate.Put(cellstate.Failing(b.r.name), b.failure, b.version)); err != nil {
		return err
	}
	return cause
}

func (b *cellBatch) skip(ctx context.Context, pos, message string) error {
	sk := cellstate.Skipped{Position: pos, Error: message, RecordedAt: time.Now().UTC()}
	changes := []*v.StateChange{cellstate.Put(cellstate.SkipKey(b.r.name, pos), sk, 0)}
	clear := b.version != 0 && b.failure.Position == pos
	if clear {
		changes = append(changes, cellstate.Delete(cellstate.Failing(b.r.name), b.version))
	}
	if err := b.update(ctx, changes...); err != nil {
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
	cell := r.app.remote.cell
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
	cell := r.app.remote.cell
	err := cellstate.Retry(ctx, cell, r.name, pos, func(ctx context.Context) error {
		raw, err := cell.ReadEvent(ctx, v.ReadEventRequest_builder{Position: pos}.Build())
		if connect.CodeOf(err) == connect.CodeNotFound {
			// Deletion left no event to retry. Complete the skip instead.
			return nil
		}
		if err != nil {
			return err
		}
		rec, err := celltail.Decode(raw.GetRecord(), r.app.remote.types)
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
	cell := a.remote.cell
	for ctx.Err() == nil {
		for j := range cell.Shards() {
			err := cellstate.FireDue(ctx, cell, j, func(sc store.Scheduled) bool { return a.engine.RunScheduled(ctx, sc) })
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
	cell := a.remote.cell
	accept := func(name string) bool { return workers[name] != nil }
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
