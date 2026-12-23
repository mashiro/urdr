package urdr

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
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

// cellBatch runs the handlers on one grant and collects what its
// acknowledgement reports.
type cellBatch struct {
	r       *Reactor
	shard   int
	records []store.Record
	// room is how many streams the grant may still park.
	room int
	// failure is what the grant retries, if anything.
	failure cellstate.Failure
	cutoff  time.Time
	halfway time.Time
	forget  []cellCleanup
	parked  map[store.StreamRef]bool
	park    []*v.ParkedEvent
	blocked *v.ParkedEvent
	errs    []eventErr
}

type cellCleanup struct {
	position string
	skipped  bool
}

// cellProgress is the outcome of a grant. An empty through acknowledges all of
// it, or nothing with blocked.
type cellProgress struct {
	through string
	forget  []cellCleanup
	park    []*v.ParkedEvent
	blocked *v.ParkedEvent
	errs    []eventErr
}

// eventErr is an event whose handler failed.
type eventErr struct {
	rec store.Record
	err error
}

// deliverCell handles each event of a grant once. A failure parks its stream
// and the other streams go on. When no more streams may be parked, the grant
// ends before the failed event and the shard waits.
func (r *Reactor) deliverCell(ctx context.Context, records []store.Record, delivery *v.PullDeliveryResponse) (cellProgress, error) {
	b := cellBatch{r: r, shard: int(records[0].Shard), records: records, room: int(delivery.GetParkRoom()), parked: map[store.StreamRef]bool{}}
	budget := remoteGrantMaxDuration
	if age := delivery.GetGrant().GetMaxAgeMillis(); age > 0 && age < budget.Milliseconds() {
		budget = time.Duration(age) * time.Millisecond
	}
	start := time.Now()
	b.halfway = start.Add(budget / 2)
	b.cutoff = start.Add(budget - min(5*time.Second, budget/5))
	active, err := b.active(delivery)
	if err != nil {
		return cellProgress{}, err
	}
	n, err := b.run(ctx, active)
	if ctx.Err() != nil {
		return cellProgress{}, ctx.Err()
	}
	if err != nil {
		return cellProgress{}, err
	}
	done := cellProgress{forget: b.forget, park: b.park, blocked: b.blocked, errs: b.errs}
	at := func(pos string) int {
		return slices.IndexFunc(records, func(rec store.Record) bool { return rec.Position() == pos })
	}
	// A parked stream comes back with the events after the failed one, and
	// with their skips.
	done.forget = slices.DeleteFunc(done.forget, func(c cellCleanup) bool {
		return slices.ContainsFunc(b.park, func(p *v.ParkedEvent) bool {
			i, failed := at(c.position), at(p.GetPosition())
			return i > failed && records[i].Stream == records[failed].Stream
		})
	})
	if n < len(active) {
		// Include the skipped events before the next one.
		for _, rec := range records {
			if rec.Position() == active[n].Position() {
				break
			}
			done.through = rec.Position()
		}
		done.forget = slices.DeleteFunc(done.forget, func(c cellCleanup) bool { return at(c.position) > at(done.through) })
	}
	return done, nil
}

// active leaves out the events that were skipped before.
func (b *cellBatch) active(delivery *v.PullDeliveryResponse) ([]store.Record, error) {
	if e := delivery.GetFailure(); e.GetVersion() != 0 {
		if err := cellstate.Decode(e, &b.failure); err != nil {
			return nil, err
		}
		if b.failure.Generation != delivery.GetGeneration() {
			b.failure = cellstate.Failure{}
		}
	}
	skipped := delivery.GetSkipped()
	if len(skipped) == 0 {
		return b.records, nil
	}
	active := make([]store.Record, 0, len(b.records))
	for i, rec := range b.records {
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

// run returns how many events the grant is done with. The others were not
// tried, except the blocked one.
func (b *cellBatch) run(ctx context.Context, records []store.Record) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}
	start := 0
	if b.r.relay != nil || b.r.batch != nil {
		n, err := b.r.runRemoteBatch(ctx, records)
		if err == nil || ctx.Err() != nil {
			return len(records), err
		}
		start = max(0, n)
		// A relay and a batch of one have tried this event alone. The events of
		// another failed batch follow one by one to find the one at fault.
		alone := b.r.relay != nil || len(records) == 1
		if !alone {
			slog.WarnContext(ctx, "urdr: a batch failed; handling its events one at a time", "reactor", b.r.name, "events", len(records), "err", err)
		}
		if alone && start < len(records) {
			if blocked, err := b.failed(ctx, records[start], err); blocked || err != nil {
				return start, err
			}
			start++
		}
	}
	// Give the first event the full lease. Once a prefix can be acknowledged,
	// leave time to commit it even when the next handler blocks.
	work := ctx
	for i := start; i < len(records); i++ {
		rec := records[i]
		if b.parked[rec.Stream] || len(b.r.handlers[rec.Stream.Type]) == 0 {
			continue
		}
		// A long call can ignore cancellation even after many quick calls.
		// Leave at least half the budget for each additional event.
		if i > 0 && !time.Now().Before(b.halfway) {
			return i, nil
		}
		if i > 0 && work == ctx {
			var cancel context.CancelFunc
			work, cancel = context.WithDeadline(ctx, b.cutoff)
			defer cancel()
		}
		if work.Err() != nil {
			return i, nil
		}
		c, err := b.r.applyCell(work, rec)
		if err != nil {
			if work.Err() != nil {
				return i, nil
			}
			if blocked, err := b.failed(ctx, rec, err); blocked || err != nil {
				return i, err
			}
			continue
		}
		if c.skipped != "" {
			if _, err := b.skip(ctx, rec, c.skipped); err != nil {
				return i, err
			}
		} else if c.stepped() {
			b.forget = append(b.forget, cellCleanup{position: rec.Position()})
		}
	}
	return len(records), nil
}

// failed parks the stream of a failed event, gives up on the event, or reports
// that the shard has to wait for it.
func (b *cellBatch) failed(ctx context.Context, rec store.Record, cause error) (blocked bool, err error) {
	pos := rec.Position()
	if errors.As(cause, new(skipError)) {
		_, err := b.skip(ctx, rec, cause.Error())
		return false, err
	}
	if d := b.r.giveUpAfter; d > 0 && b.failure.Position == pos && time.Since(b.failure.Since) >= d {
		skipped, err := b.skip(ctx, rec, cause.Error(), cellstate.Instant(b.shard, store.RequestSkipFailed, b.r.name, pos, giveUpActor))
		if skipped || err != nil {
			return false, err
		}
	}
	b.errs = append(b.errs, eventErr{rec, cause})
	event := v.ParkedEvent_builder{Position: pos, Error: errorText(cause)}.Build()
	if len(b.park) >= b.room {
		b.blocked = event
		return true, nil
	}
	b.parked[rec.Stream] = true
	b.park = append(b.park, event)
	return false, nil
}

// errorText bounds an error message to what every Cell can store.
func errorText(err error) string {
	const limit = 4096
	text := err.Error()
	if len(text) > limit {
		text = text[:limit]
	}
	return strings.ToValidUTF8(text, "")
}

// skip gives up on an event. With an audit record it is urdr that gives up, and
// it does not while the reactor is paused.
func (b *cellBatch) skip(ctx context.Context, rec store.Record, message string, audit ...*v.StateChange) (bool, error) {
	pos := rec.Position()
	key := cellstate.SkipKey(b.r.name, pos)
	sk := cellstate.Skipped{Position: pos, Error: message, RecordedAt: time.Now().UTC()}
	cell := b.r.app.cell
	req := v.ApplyStateRequest_builder{Shard: int32(b.shard), Subscriber: b.r.name, Changes: append(audit, cellstate.Put(key, sk, 0))}
	if len(audit) > 0 {
		req.Generation = &b.failure.Generation
	} else {
		req.HandlerVersion = &b.r.version
	}
	_, err := cell.ApplyState(ctx, req.Build())
	if connect.CodeOf(err) == connect.CodeAborted {
		// An operator skipped it meanwhile, or a pause began.
		n, err := cellstate.Get(ctx, cell, b.shard, key, nil)
		if err != nil || n == 0 {
			return false, err
		}
	} else if err != nil {
		return false, err
	}
	b.forget = append(b.forget, cellCleanup{position: pos, skipped: true})
	return true, nil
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
