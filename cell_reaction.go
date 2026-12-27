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
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// applyCell handles one event. undecidedSend tells that a send of an earlier run has
// no decision yet.
func (r *reactor) applyCell(ctx context.Context, rec store.Record, undecidedSend bool) (*cause, error) {
	c, err := r.react(ctx, rec, nil)
	if err != nil {
		return c, err
	}
	if undecidedSend {
		if err := r.finishSends(ctx, rec.Position, rec.Shard, c.started); err != nil {
			return nil, err
		}
	}
	if err := c.storeTimers(ctx); err != nil {
		return nil, undecided(err)
	}
	return c, nil
}

// cellBatch runs the handlers on one grant and collects what its
// acknowledgement reports.
type cellBatch struct {
	r       *reactor
	shard   int
	records []store.Record
	// room is how many streams the grant may still park after a failure.
	room int
	// failures are what the grant retries, by position.
	failures   map[string]*v.DeliveryFailure
	generation uint64
	contract   uint64
	cutoff     time.Time
	halfway    time.Time
	parked     map[store.StreamRef]bool
	park       []*v.ParkedEvent
	blocked    *v.ParkedEvent
	errs       []eventErr
	revoked    bool
	// undecided are the positions of the events with a send that has no decision.
	undecided map[string]bool
	// skips counts the events that a handler or WithGiveUpAfter skipped.
	skips int
}

// cellProgress is the outcome of a grant. An empty through acknowledges all of
// it, or nothing with blocked.
type cellProgress struct {
	revoked bool
	// none is a grant without a result, which goes back as it is.
	none    bool
	through string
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
// ends before the failed event and the shard waits. contract is the version of the
// emission contract that the grant was pulled under.
func (r *reactor) deliverCell(ctx context.Context, records []store.Record, delivery *v.PullDeliveryResponse, contract uint64) (cellProgress, error) {
	b := cellBatch{r: r, shard: records[0].Shard, records: records, room: int(delivery.GetParkRoom()), parked: map[store.StreamRef]bool{}, failures: map[string]*v.DeliveryFailure{}, generation: delivery.GetGeneration(), contract: contract}
	for _, f := range delivery.GetFailures() {
		b.failures[f.GetPosition()] = f
	}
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
	for _, i := range delivery.GetUndecided() {
		if int(i) >= len(records) {
			return cellProgress{}, connect.NewError(connect.CodeDataLoss, "invalid indexes of undecided sends")
		}
		if b.undecided == nil {
			b.undecided = map[string]bool{}
		}
		b.undecided[records[i].Position] = true
	}
	n, err := b.run(ctx, active)
	if b.revoked {
		return cellProgress{revoked: true}, nil
	}
	if ctx.Err() != nil && err != nil {
		err = nil // The process stops. What it has handled is done.
	}
	if unavailable(err) && n < len(active) {
		if !errors.Is(err, errAtCapacity) {
			b.errs = append(b.errs, eventErr{active[n], err})
		}
		err = nil
	}
	if err != nil {
		return cellProgress{}, err
	}
	for _, rec := range active[:n] {
		// The reason why it waited has gone, for example with a deleted stream. What waits
		// for the same reason need not wait for its own time.
		if needs := b.failures[rec.Position].GetNeeds(); needs != "" && !b.parked[rec.Stream] {
			r.knows.learn(needs, contract)
		}
	}
	done := cellProgress{park: b.park, blocked: b.blocked, errs: b.errs, skips: b.skips}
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
	}
	done.none = n < len(active) && done.through == "" && done.blocked == nil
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
		if err == nil {
			return len(records), nil
		}
		start = max(0, n)
		if ctx.Err() != nil {
			return start, err
		}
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
			if blocked, err := b.failed(ctx, records[start], err, false); blocked || err != nil {
				return start, err
			}
			start++
		}
	}
	unmet := b.r.unmetWaits(ctx, records)
	if ctx.Err() != nil {
		return start, ctx.Err()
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
			c, err = b.r.applyCell(work, rec, b.undecided[rec.Position])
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
			if blocked, err := b.failed(ctx, rec, err, c != nil && c.unreadStep); blocked || err != nil {
				return i, err
			}
			continue
		}
		if c.skipped != "" {
			if work.Err() != nil {
				// The end of the context can be why the handler gave up.
				return i, nil
			}
			b.skips++
		}
	}
	if split {
		b.r.split.Delete(b.shard)
	}
	return len(records), nil
}

// failed parks the stream of a failed event, gives up on the event, or reports
// that the shard has to wait for it. unreadStep tells that the release failed and
// not the event, so nobody gives up on it.
func (b *cellBatch) failed(ctx context.Context, rec store.Record, cause error, unreadStep bool) (blocked bool, err error) {
	pos := rec.Position
	if errors.As(cause, new(skipError)) {
		slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", b.r.name, "position", pos, "err", cause)
		b.skips++
		return false, nil
	}
	if isEventUnknown(cause) {
		// The event did not fail. A process of the release that knows the other event
		// can take it, so nobody counts this or gives up.
		event := v.ParkedEvent_builder{Position: pos, Error: errorText(cause.Error()), Waiting: true}
		// Otherwise another application is behind, and the time tells when it goes on.
		if need, id, source := cellatomic.UnknownEvent(cause); !isRemote(cause) && source == b.r.app.source {
			// Only the contract tells what the rows of a list lack. A process that learns
			// from it that it can go on says so.
			need.Other = id != "" && rec.Stream != store.StreamRef{Type: need.Type, ID: id}
			event.Needs, event.Elsewhere = need.String(), need.Other
			b.r.knows.drop(event.Needs, b.contract)
		}
		return b.parkEvent(rec, event.Build()), nil
	}
	if d, counted := b.r.giveUpAfter, b.failures[pos].GetCountedMicros(); d > 0 && !unreadStep && counted != 0 && time.Since(time.UnixMicro(counted)) >= d {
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
			b.skips++
			return false, nil
		}
	}
	b.errs = append(b.errs, eventErr{rec, cause})
	return b.parkEvent(rec, v.ParkedEvent_builder{Position: pos, Error: errorText(cause.Error()), UnreadStep: unreadStep}.Build()), nil
}

// parkEvent parks the stream of an event, or reports that the shard has to wait
// for it because no more streams may be parked.
func (b *cellBatch) parkEvent(rec store.Record, event *v.ParkedEvent) (blocked bool) {
	// An event that waits for a process which knows another one takes no room. With the limit 0 the group
	// asks for the order of the shard, and nothing passes it.
	if (event.GetNeeds() == "" || b.r.maxParked == 0) && b.room <= 0 {
		b.blocked = event
		return true
	}
	if event.GetNeeds() == "" {
		b.room--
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

func (r *reactor) skipCell(ctx context.Context, pos string) error {
	err := r.requestSkip(ctx, v.SkipFailureRequest_builder{Subscriber: r.name, Position: pos, Actor: ActorFrom(ctx)}.Build())
	return undecided(err)
}

func (a *App) runCellTimers(ctx context.Context) {
	cell := a.cell
	retries := new(cellstate.Retries)
	defer retries.Wait()
	work := cellstate.TimerWorker{Retries: retries, Poller: NewID(), Group: a.engine.Commands(), Runs: a.engine.Runs, Targets: a.engine.Targets, Run: func(sc store.Scheduled) cellstate.Ran {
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
