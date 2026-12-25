package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

func (c *cause) readSteps(ctx context.Context) ([]store.Step, error) {
	var steps []store.Step
	prefix := cellstate.StepPrefix(c.reactor, c.eventRecord.Position)
	err := cellstate.Walk(ctx, c.app.cell, c.eventRecord.Shard, prefix, func(e *v.StateEntry) error {
		var st store.Step
		if err := cellstate.Decode(e, &st); err != nil {
			return err
		}
		steps = append(steps, st)
		return nil
	})
	return steps, undecided(err)
}

// recordCellStep records a step under the grant that delivered the event. The
// Cell refuses it once another worker may have the event.
func (c *cause) recordCellStep(ctx context.Context, st store.Step) (store.Step, error) {
	grant, _ := ctx.Value(deliveryGrantKey{}).(*deliveryGrant)
	if grant == nil {
		return st, connect.NewError(connect.CodeFailedPrecondition, "a step needs the delivery of its event")
	}
	cell, pos := c.app.cell, c.eventRecord.Position
	key := cellstate.StepPrefix(c.reactor, pos) + cellstate.Component(st.Name)
	r := v.ApplyDeliveryRequest_builder{SourceEpoch: grant.epoch, Subscriber: c.reactor, Position: pos, Changes: []*v.StateChange{cellstate.Put(key, st, 0)}}.Build()
	for {
		r.SetGrantId(grant.id())
		_, err := cell.ApplyDelivery(ctx, r)
		if connect.CodeOf(err) != connect.CodeAborted {
			return st, undecided(err)
		}
		var first store.Step
		n, err := cellstate.Get(ctx, cell, c.eventRecord.Shard, key, &first)
		if err != nil || n != 0 {
			return first, undecided(err)
		}
	}
}

// recoverSteps finishes cleanup interrupted between a successful Ack and
// ForgetSteps. A shard whose lane is damaged keeps its steps for the operator.
func (r *Reactor) recoverSteps(ctx context.Context) error {
	cell := r.app.stateIn(ctx)
	var damaged error
	for j := range cell.Shards() {
		err := cellstate.Walk(ctx, cell, j, cellstate.StepRoot(r.name), func(e *v.StateEntry) error {
			pos := cellstate.StepPosition(e.GetKey())
			ack, err := cell.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: r.name, Position: pos}.Build())
			if err != nil || !ack.GetPassed() {
				return err
			}
			err = cellstate.Apply(ctx, cell, j, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
			if connect.CodeOf(err) == connect.CodeAborted {
				// Another worker already cleaned this version.
				return nil
			}
			return err
		})
		if connect.CodeOf(err) == connect.CodeDataLoss {
			damaged = errors.Join(damaged, fmt.Errorf("shard %d: %w", j, err))
		} else if err != nil {
			return errors.Join(damaged, err)
		}
	}
	return damaged
}

func (r *Reactor) applyCell(ctx context.Context, rec store.Record) (*cause, error) {
	c, err := r.react(ctx, rec, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := c.storeTimers(ctx); err != nil {
		c.keep(ctx)
		return nil, undecided(err)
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
	// failure is what the grant retries, or nil.
	failure    *v.DeliveryFailure
	generation uint64
	cutoff     time.Time
	halfway    time.Time
	// forget holds the positions of the events whose steps go after the
	// acknowledgement: handled ones with steps, and skipped ones.
	forget  []string
	parked  map[store.StreamRef]bool
	park    []*v.ParkedEvent
	blocked *v.ParkedEvent
	errs    []eventErr
	revoked bool
	// skips counts the events that a handler or WithGiveUpAfter skipped.
	skips int
}

// cellProgress is the outcome of a grant. An empty through acknowledges all of
// it, or nothing with blocked.
type cellProgress struct {
	revoked bool
	outage  error
	through string
	forget  []string
	park    []*v.ParkedEvent
	blocked *v.ParkedEvent
	errs    []eventErr
	// skips counts the skipped events among the acknowledged ones.
	skips int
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
	b := cellBatch{r: r, shard: records[0].Shard, records: records, room: int(delivery.GetParkRoom()), parked: map[store.StreamRef]bool{}, failure: delivery.GetFailure(), generation: delivery.GetGeneration()}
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
	if b.revoked {
		return cellProgress{revoked: true}, nil
	}
	var deferred error
	if unavailable(err) && n < len(active) {
		deferred = err
		if !errors.Is(err, errAtCapacity) {
			b.errs = append(b.errs, eventErr{active[n], err})
		}
		err = nil
	}
	if ctx.Err() != nil {
		return cellProgress{}, ctx.Err()
	}
	if err != nil {
		return cellProgress{}, err
	}
	done := cellProgress{outage: deferred, forget: b.forget, park: b.park, blocked: b.blocked, errs: b.errs, skips: b.skips}
	at := func(pos string) int {
		return slices.IndexFunc(records, func(rec store.Record) bool { return rec.Position == pos })
	}
	if n < len(active) {
		// Include the skipped events before the next one.
		for _, rec := range records {
			if rec.Position == active[n].Position {
				break
			}
			done.through = rec.Position
		}
		done.forget = slices.DeleteFunc(done.forget, func(pos string) bool { return at(pos) > at(done.through) })
	}
	for _, i := range delivery.GetSkipped() {
		if n == len(active) || int(i) <= at(done.through) {
			done.skips++
		}
	}
	return done, nil
}

// active leaves out the events that SkipFailure gave up on.
func (b *cellBatch) active(delivery *v.PullDeliveryResponse) ([]store.Record, error) {
	skipped := delivery.GetSkipped()
	if len(skipped) == 0 {
		return b.records, nil
	}
	active := make([]store.Record, 0, len(b.records))
	for i, rec := range b.records {
		if len(skipped) > 0 && skipped[0] == uint32(i) {
			b.forget = append(b.forget, rec.Position)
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
	// A shard-ordered relay must hear back about each message before
	// offering the next one. Use its individual handler below even when
	// the Cell grants several streams together.
	_, split := b.r.split.Load(b.shard)
	if !split && (b.r.batch != nil || (b.r.relay != nil && b.r.maxParked > 0)) {
		n, err := b.r.runRemoteBatch(ctx, records)
		if err == nil || ctx.Err() != nil {
			return len(records), err
		}
		start = max(0, n)
		if unavailable(err) {
			return start, err
		}
		// A relay may have sent just one message even for a grant
		// with many events. Only split a rejected multi-message batch.
		_, rejected := err.(rejectedBatch)
		alone := (b.r.relay != nil && !rejected) || len(records) == 1
		if !alone {
			if b.r.destination != nil {
				b.r.split.Store(b.shard, true)
				split = true
			}
			slog.WarnContext(ctx, "urdr: a batch failed; handling its events one at a time", "reactor", b.r.name, "events", len(records), "err", err)
		}
		if alone && start < len(records) {
			if blocked, err := b.failed(ctx, records[start], err); blocked || err != nil {
				return start, err
			}
			start++
		}
	}
	unmet := b.r.unmetWaits(ctx, records)
	if ctx.Err() != nil {
		return 0, ctx.Err()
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
		if views := unmet[rec.Position]; views != nil {
			ready, blocked, err := b.wait(work, rec, views)
			if work.Err() != nil || blocked {
				return i, nil
			}
			if err != nil {
				return i, err
			}
			if !ready {
				continue
			}
		}
		var c *cause
		apply := func() error {
			var err error
			c, err = b.r.applyCell(work, rec)
			return err
		}
		var err error
		if b.r.relay == nil {
			err = b.r.destination.attempt(work, apply)
		} else {
			err = apply()
		}
		if unavailable(err) {
			return i, err
		}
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
			b.skips++
		}
		if c.stepped() {
			b.forget = append(b.forget, rec.Position)
		}
	}
	if split {
		b.r.split.Delete(b.shard)
	}
	return len(records), nil
}

// failed parks the stream of a failed event, gives up on the event, or reports
// that the shard has to wait for it.
func (b *cellBatch) failed(ctx context.Context, rec store.Record, cause error) (blocked bool, err error) {
	pos := rec.Position
	if errors.As(cause, new(skipError)) {
		slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", b.r.name, "position", pos, "err", cause)
		b.skips++
		return false, nil
	}
	if d := b.r.giveUpAfter; d > 0 && b.failure.GetPosition() == pos && time.Since(time.UnixMicro(b.failure.GetSinceMicros())) >= d {
		gone, err := b.giveUp(ctx, rec)
		if err != nil {
			return false, err
		}
		if gone {
			slog.ErrorContext(ctx, "urdr: gave up on an event that keeps failing", "reactor", b.r.name, "position", pos, "after", d, "err", cause)
			if b.r.contract != nil {
				// An Action skip revoked this grant. Reacquire even the
				// unacknowledged prefix before invoking another handler.
				b.revoked = true
				return true, nil
			}
			b.forget = append(b.forget, pos)
			b.skips++
			return false, nil
		}
	}
	b.errs = append(b.errs, eventErr{rec, cause})
	return b.parkEvent(rec, v.ParkedEvent_builder{Position: pos, Error: errorText(cause.Error())}.Build()), nil
}

// parkEvent parks the stream of an event, or reports that the shard has to wait
// for it because no more streams may be parked.
func (b *cellBatch) parkEvent(rec store.Record, event *v.ParkedEvent) (blocked bool) {
	if len(b.park) >= b.room {
		b.blocked = event
		return true
	}
	b.parked[rec.Stream] = true
	b.park = append(b.park, event)
	return false
}

// errorText bounds an error message to what every Cell can store.
func errorText(text string) string {
	const limit = 4096
	if len(text) > limit {
		text = text[:limit]
	}
	return strings.ToValidUTF8(text, "")
}

// giveUp skips the event a grant retries, for WithGiveUpAfter. It reports false
// when a pause or an operator came first. The event then fails like any other.
func (b *cellBatch) giveUp(ctx context.Context, rec store.Record) (bool, error) {
	err := b.r.requestSkip(ctx, v.SkipFailureRequest_builder{Subscriber: b.r.name, Position: rec.Position, Actor: giveUpActor, Generation: &b.generation, SourceEpoch: b.r.app.workIn(ctx).epoch}.Build())
	if code := connect.CodeOf(err); code == connect.CodeAborted || code == connect.CodeFailedPrecondition {
		return false, nil
	}
	return err == nil, err
}

func (r *Reactor) skipCell(ctx context.Context, pos string) error {
	err := r.requestSkip(ctx, v.SkipFailureRequest_builder{Subscriber: r.name, Position: pos, Actor: ActorFrom(ctx)}.Build())
	return undecided(err)
}

func (a *App) runCellTimers(ctx context.Context) {
	cell := a.cell
	work := cellstate.TimerWorker{Poller: NewID(), Group: a.engine.Commands(), Runs: a.engine.Runs, Accepts: a.engine.Accepts, Run: func(sc store.Scheduled) bool {
		return a.engine.RunScheduled(a.ownWork().in(ctx), sc)
	}}
	observed, sweeps := make([]int, cell.Shards()), make([]cellstate.DueSweep, cell.Shards())
	defer func() {
		for _, n := range observed {
			a.overdue.Add(-int64(n))
		}
	}()
	for ctx.Err() == nil {
		var failed error
		failures := 0
		for j := range cell.Shards() {
			err := cellstate.FireDue(ctx, a.stateIn(ctx), j, work, &sweeps[j], func(n int) {
				if prior := observed[j]; prior != n {
					observed[j] = n
					a.overdue.Add(int64(n - prior))
				}
			})
			if ctx.Err() != nil {
				return
			}
			// The timers of the other shards do not wait for this one.
			if err != nil {
				if failures++; failures == 1 {
					failed = fmt.Errorf("shard %d: %w", j, err)
				}
			}
		}
		if failed != nil {
			slog.WarnContext(ctx, "urdr: processing cell timers", "failed_shards", failures, "err", failed)
		}
		if !engine.Sleep(ctx, 250*time.Millisecond) {
			return
		}
	}
}
