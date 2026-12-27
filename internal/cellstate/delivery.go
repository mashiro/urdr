package cellstate

import (
	"context"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Delivery tells a worker about the failure entries of the shard or of the parked
// streams it is granted, and about the sends of its events that have no decision
// yet. A skip holds in every generation.
func Delivery(grant *v.PullResponse, generation uint64, failures []*v.StateEntry, pending PendingEffects) (*v.PullDeliveryResponse, error) {
	d := v.PullDeliveryResponse_builder{Grant: grant, Generation: generation}
	if len(pending) > 0 {
		for i, rec := range grant.GetRecords() {
			if _, ok := pending[rec.GetPosition()]; ok {
				d.Undecided = append(d.Undecided, uint32(i))
			}
		}
	}
	skipped := map[string]bool{}
	for _, failure := range failures {
		if failure.GetVersion() == 0 {
			continue
		}
		var f Failure
		if err := Decode(failure, &f); err != nil {
			return nil, err
		}
		if f.Reserved() {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "a View omission is awaiting confirmation")
		}
		if f.active(generation) {
			d.Failures = append(d.Failures, f.message(generation))
		}
		for _, pos := range f.Skipped {
			skipped[pos] = true
		}
	}
	for i, rec := range grant.GetRecords() {
		if skipped[rec.GetPosition()] {
			d.Skipped = append(d.Skipped, uint32(i))
		}
	}
	return d.Build(), nil
}

// Failure is an event that a subscriber keeps failing on. One of them can stop
// a shard. A parked stream has its own, with Stream and Next.
type Failure struct {
	Case             string `json:",omitempty"`
	Reservation      string `json:",omitempty"`
	Generation       uint64
	Position, Error  string
	Since, UpdatedAt time.Time
	// Failures counts them in a row on this event.
	Failures int `json:",omitempty"`
	// Unread is how many of them there were up to the last one of a step that
	// the release could not read (ParkedEvent.unread_step). The ones after it
	// are of the event, and Counted is when they began. It is later by the time that
	// the event has waited since, and zero if it is Since.
	Unread  int       `json:",omitempty"`
	Counted time.Time `json:",omitzero"`
	// Waits counts the checks of an event that waits for a View or for another
	// process. It has not failed since, and Since is when it began to wait. It keeps
	// the failures before that, which began at FailedSince.
	Waits       int       `json:",omitempty"`
	FailedSince time.Time `json:",omitzero"`
	// Needs names the event that a worker has to know to handle this one. RetryAt is
	// zero then, unless every worker tries again after a while.
	Needs   string    `json:",omitempty"`
	RetryAt time.Time `json:",omitzero"`
	// Stopped ends the retries until a new generation.
	Stopped bool `json:",omitempty"`
	// Skipped holds the positions of skipped events that the subscriber has
	// not passed yet. A shard can have several: after a skip it can fail on
	// an earlier event, of a stream that was parked before.
	Skipped []string `json:",omitempty"`
	// ByOperator holds the ones among Skipped that an operator skipped. A worker
	// gave up on the others, or their update turned out to be applied, or another
	// subscriber skipped them.
	ByOperator []string `json:",omitempty"`
	// Stream has unread events from version Next. Without an Error it is
	// catching up.
	Stream store.StreamRef `json:",omitzero"`
	Next   uint64          `json:",omitempty"`
}

// message is what callers of a Cell see of a failure. An unpaused subscriber
// has retried the failures of generations before this one at once.
func (f Failure) message(generation uint64) *v.DeliveryFailure {
	m := v.DeliveryFailure_builder{StreamType: f.Stream.Type, StreamId: f.Stream.ID, Version: f.Next}
	if f.Position != "" && !f.skips(f.Position) {
		m.Position, m.Error, m.Failures, m.Waiting = f.Position, f.Error, uint32(f.Failures), f.Waits > 0
		m.Needs = f.Needs
		m.SinceMicros, m.UpdatedMicros = f.Since.UnixMicro(), f.UpdatedAt.UnixMicro()
		switch {
		case f.Waits > 0: // Only the next failure tells how long it waited.
		case !f.Counted.IsZero():
			m.CountedMicros = f.Counted.UnixMicro()
		case f.Unread == 0:
			m.CountedMicros = m.SinceMicros
		}
	}
	retry := f.RetryAt
	if f.Generation < generation && !f.UpdatedAt.IsZero() {
		retry = f.UpdatedAt
	} else if f.Stopped {
		retry = time.Time{}
	}
	if !retry.IsZero() {
		m.RetryMicros = retry.UnixMicro()
	}
	return m.Build()
}

// Failing is the key of the failure that stops this subscriber on a shard.
func Failing(name string) string { return "failing/" + Component(name) }

// StepRoot groups the steps a group may need to recover on restart.
func StepRoot(name string) string { return "step/" + Component(name) + "/" }

// StepPrefix groups completed effects of one event.
func StepPrefix(name, pos string) string { return StepRoot(name) + pos + "/" }

// failureAt reads the failure at pos, or the first one of the current
// generation when pos is empty. A named one can be older: it is listed until
// its next attempt. It gets the current generation. The entry that holds it is
// nil when there is none. Without parked it reads only the failures that stop a
// shard.
func failureAt(ctx context.Context, c Storage, name, pos string, parked bool) (f Failure, j int, found *v.StateEntry, paused bool, err error) {
	first, end := 0, c.Shards()
	if pos != "" {
		if first, err = c.ShardOf(pos); err != nil {
			return Failure{}, 0, nil, false, err
		}
		end = first + 1
	}
	for j := first; j < end; j++ {
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Subscriber: name, Keys: []string{Failing(name)}}.Build())
		if err != nil {
			return Failure{}, 0, nil, false, err
		}
		if res.GetPaused() {
			return Failure{}, 0, nil, true, nil
		}
		if len(res.GetEntries()) != 1 {
			return Failure{}, 0, nil, false, connect.NewError(connect.CodeDataLoss, "incomplete failure read")
		}
		look := func(e *v.StateEntry) error {
			var next Failure
			if e.GetVersion() == 0 || found != nil {
				return nil
			}
			if err := Decode(e, &next); err != nil {
				return err
			}
			if pos == "" && next.active(res.GetGeneration()) && next.Waits == 0 || pos != "" && next.Position == pos && !next.skips(pos) {
				next.Generation = res.GetGeneration()
				f, found = next, e
			}
			return nil
		}
		if err := look(res.GetEntries()[0]); err != nil {
			return Failure{}, 0, nil, false, err
		}
		if found == nil && parked {
			if err := Walk(ctx, c, j, ParkedRoot(name), look); err != nil {
				return Failure{}, 0, nil, false, err
			}
		}
		if found != nil {
			return f, j, found, false, nil
		}
	}
	return Failure{}, 0, nil, false, nil
}

// ReadFailure implements the call of a Cell that keeps its failures here.
func ReadFailure(ctx context.Context, c Storage, r *v.ReadFailureRequest) (*v.ReadFailureResponse, error) {
	f, _, found, _, err := failureAt(ctx, c, r.GetSubscriber(), "", !r.GetShardsOnly())
	if err != nil {
		return nil, err
	}
	out := v.ReadFailureResponse_builder{}
	if found != nil {
		out.Failure = f.message(f.Generation)
	}
	return out.Build(), nil
}

// Reserved reports a pending operator decision on this failure. A new
// worker generation must not restart this event until the decision commits.
func (f Failure) Reserved() bool { return f.Reservation != "" }

// active reports a failure of the current generation that nobody skipped.
func (f Failure) active(generation uint64) bool {
	return f.Position != "" && f.Generation == generation && !f.skips(f.Position)
}

// skips reports whether the event at pos was skipped.
func (f Failure) skips(pos string) bool { return slices.Contains(f.Skipped, pos) }

func (f *Failure) markSkipped(actor string) {
	f.Skipped, f.Stopped, f.RetryAt = append(f.Skipped, f.Position), false, f.UpdatedAt
	if actor != GiveUpActor {
		f.ByOperator = append(f.ByOperator, f.Position)
	}
}

// GiveUpActor is the actor of a skip that no operator asked for.
const GiveUpActor = "urdr"

// SkipFailure implements the call of a Cell that keeps its failures here. The
// next grant goes on after the event. The Cell has refused a position that it
// could not have issued.
func SkipFailure(ctx context.Context, c Storage, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	return skip(ctx, c, r, nil)
}

func skip(ctx context.Context, c Storage, r *v.SkipFailureRequest, op *actionSkip) (*v.SkipFailureResponse, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	for {
		if op != nil {
			found, err := op.confirm(ctx, c)
			if err != nil || found {
				return v.SkipFailureResponse_builder{Position: pos}.Build(), err
			}
		}
		f, j, entry, paused, err := failureAt(ctx, c, name, pos, true)
		if err != nil {
			return nil, err
		}
		if paused {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "subscriber is paused")
		}
		if entry == nil {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s is not failing at that position", name)
		}
		if r.HasGeneration() && r.GetGeneration() != f.Generation {
			return nil, connect.NewError(connect.CodeAborted, "subscriber generation changed")
		}
		request := skipRequest(j, name, f, r.GetActor())
		if op != nil {
			if err := op.prepare(ctx, c, f); err != nil {
				return nil, err
			}
			request.Operation = op.record.Operation
		}
		// The Cell recorded the failure, so by its clock that time has passed. The
		// clock here can be ahead.
		f.markSkipped(r.GetActor())
		changes := append([]*v.StateChange{Put(entry.GetKey(), f, int64(entry.GetVersion()))}, request.records()...)
		if op != nil {
			changes = append(changes, Put(op.key(), op.record, 0))
		}
		_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name, Generation: &f.Generation, Changes: changes, SourceEpoch: r.GetSourceEpoch()}.Build())
		done := v.SkipFailureResponse_builder{Position: f.Position}.Build()
		if err == nil {
			if op != nil {
				return done, op.ledger.FinishActionSkip(ctx, op.record.Ledger, op.record.ActionSkip)
			}
			return done, nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
		if op != nil {
			continue
		}
		// The write may have taken effect all the same. A worker can have passed
		// the event since, so only the record of the request tells.
		var stored Request
		if _, err := Get(ctx, c, j, request.key(), &stored); err != nil {
			return nil, err
		}
		if stored.ID == request.ID && stored.Name == name && stored.Position == f.Position && stored.Actor == request.Actor {
			return done, nil
		}
		// Someone else may have skipped the event at the same time.
		var now Failure
		if _, err := Get(ctx, c, j, entry.GetKey(), &now); err != nil {
			return nil, err
		}
		if now.skips(f.Position) {
			return done, nil
		}
		pos = f.Position
	}
}

// ForgetSteps removes effects only after acknowledgement.
func ForgetSteps(ctx context.Context, c Storage, name, pos string) error {
	j, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	prefix := StepPrefix(name, pos)
	for {
		entries, err := Scan(ctx, c, j, prefix, "", 128)
		if err != nil {
			return err
		}
		var changes []*v.StateChange
		for _, e := range entries {
			changes = append(changes, Delete(e.GetKey(), int64(e.GetVersion())))
		}
		if err := Apply(ctx, c, j, changes...); err != nil {
			return err
		}
		if len(entries) < 128 {
			return nil
		}
	}
}

// StepPosition extracts the scoped event position from a recorded step.
// A retired group may have left effects behind after acknowledging.
func StepPosition(key string) string {
	rest, ok := strings.CutPrefix(key, "step/")
	if !ok {
		return ""
	}
	_, rest, ok = strings.Cut(rest, "/")
	if !ok {
		return ""
	}
	pos, _, ok := strings.Cut(rest, "/")
	if !ok {
		return ""
	}
	return pos
}
