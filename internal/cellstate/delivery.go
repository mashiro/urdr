package cellstate

import (
	"context"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Delivery returns only the skipped indexes in this grant. Retried skips
// still suppress redelivery until the original grant passes.
func Delivery(grant *v.PullResponse, generation uint64, failure *v.StateEntry, skipped func(string) bool) (*v.PullDeliveryResponse, error) {
	d := v.PullDeliveryResponse_builder{Grant: grant, Generation: generation}
	if failure.GetVersion() != 0 {
		var f Failure
		if err := Decode(failure, &f); err != nil {
			return nil, err
		}
		if f.active(generation) {
			d.Failure = f.message(generation)
		}
	}
	if skipped != nil {
		for i, rec := range grant.GetRecords() {
			if skipped(rec.GetPosition()) {
				d.Skipped = append(d.Skipped, uint32(i))
			}
		}
	}
	return d.Build(), nil
}

// Failure is an event that a subscriber keeps failing on. One of them can stop
// a shard. A parked stream has its own, with Stream and Next.
type Failure struct {
	Generation       uint64
	Position, Error  string
	Since, UpdatedAt time.Time
	// Failures counts them in a row on this event.
	Failures int       `json:",omitempty"`
	RetryAt  time.Time `json:",omitzero"`
	// Stopped ends the retries until a new generation.
	Stopped bool `json:",omitempty"`
	// Skipped marks a failure that an operator skipped. The next grant
	// passes the event and removes the mark.
	Skipped bool `json:",omitempty"`
	// Stream has unread events from version Next. Without an Error it is
	// catching up.
	Stream store.StreamRef `json:",omitzero"`
	Next   uint64          `json:",omitempty"`
}

// message is what callers of a Cell see of a failure. An unpaused subscriber
// has retried the failures of generations before this one at once.
func (f Failure) message(generation uint64) *v.DeliveryFailure {
	m := v.DeliveryFailure_builder{StreamType: f.Stream.Type, StreamId: f.Stream.ID, Version: f.Next}
	if f.Position != "" && !f.Skipped {
		m.Position, m.Error, m.Failures = f.Position, f.Error, uint32(f.Failures)
		m.SinceMicros, m.UpdatedMicros = f.Since.UnixMicro(), f.UpdatedAt.UnixMicro()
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

// Skipped records an event that needs an explicit retry.
type Skipped struct {
	Position, Error string
	RecordedAt      time.Time
}

// Failing is the key of the failure that stops this subscriber on a shard.
func Failing(name string) string { return "failing/" + Component(name) }

// SkipKey identifies one durable skip by its scoped position.
func SkipKey(name, pos string) string { return "skipped/" + Component(name) + "/" + pos }

// StepRoot groups the steps a reactor may need to recover on restart.
func StepRoot(name string) string { return "step/" + Component(name) + "/" }

// StepPrefix groups completed effects of one event.
func StepPrefix(name, pos string) string { return StepRoot(name) + pos + "/" }

// ListSkipped pages in shard and key order, resuming after an opaque position.
func ListSkipped(ctx context.Context, c Storage, name, after string, limit int) ([]Skipped, string, error) {
	if limit <= 0 {
		limit = 100
	}
	j := 0
	prefix := SkipKey(name, "")
	if after != "" {
		var err error
		j, err = c.ShardOf(after)
		if err != nil {
			return nil, "", err
		}
		after = prefix + after
	}
	var out []Skipped
	for ; j < c.Shards(); j++ {
		for {
			count := min(128, limit-len(out)+1)
			entries, err := Scan(ctx, c, j, prefix, after, count)
			if err != nil {
				return nil, "", err
			}
			for _, e := range entries {
				after = e.GetKey()
				var sk SkipRecord
				if err := Decode(e, &sk); err != nil {
					return nil, "", err
				}
				if sk.Retried {
					continue
				}
				if len(out) == limit {
					return out, out[len(out)-1].Position, nil
				}
				out = append(out, sk.Skipped)
			}
			if len(entries) < count {
				break
			}
		}
		after = ""
	}
	return out, "", nil
}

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
			if pos == "" && next.active(res.GetGeneration()) || pos != "" && next.Position == pos && !next.Skipped {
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

// active reports a failure of the current generation that nobody skipped.
func (f Failure) active(generation uint64) bool {
	return f.Position != "" && f.Generation == generation && !f.Skipped
}

// SkipFailure implements the call of a Cell that keeps its failures here. The
// next grant goes on after the event.
func SkipFailure(ctx context.Context, c Storage, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	// A worker can give up on the event and stop before its acknowledgement.
	// The event is also listed when a write took effect but reported a conflict.
	listed := false
	for {
		f, j, entry, paused, err := failureAt(ctx, c, name, pos, true)
		if err != nil {
			return nil, err
		}
		if entry == nil && listed {
			return v.SkipFailureResponse_builder{Position: pos}.Build(), nil
		}
		if paused {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "subscriber is paused")
		}
		if entry == nil {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s is not failing at that position", name)
		}
		now := time.Now().UTC()
		sk := Skipped{Position: f.Position, Error: f.Error, RecordedAt: now}
		// The Cell recorded the failure, so by its clock that time has passed. The
		// clock here can be ahead.
		f.Skipped, f.Stopped, f.RetryAt = true, false, f.UpdatedAt
		changes := []*v.StateChange{Put(entry.GetKey(), f, int64(entry.GetVersion())), Instant(j, store.RequestSkipFailed, name, f.Position, r.GetActor())}
		if !listed {
			changes = append(changes, Put(SkipKey(name, f.Position), sk, 0))
		}
		_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name, Generation: &f.Generation, Changes: changes}.Build())
		if err == nil {
			return v.SkipFailureResponse_builder{Position: f.Position}.Build(), nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
		n, err := Get(ctx, c, j, SkipKey(name, f.Position), nil)
		if err != nil {
			return nil, err
		}
		listed = n != 0
		pos = f.Position
	}
}

// ForgetSteps removes effects only after acknowledgement or a successful retry.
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

// SkipRecord keeps the skip visible to redelivery until both the original
// grant and the manual retry have completed, in either order.
type SkipRecord struct {
	Skipped
	Lease   time.Time
	Retried bool
}

// Retry claims one skipped event across all workers and operator clients.
// Only a worker at the subscriber's handler version may claim it.
func Retry(ctx context.Context, c Storage, name string, version uint64, pos string, handler func(context.Context) error) error {
	j, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	key := SkipKey(name, pos)
	var sk SkipRecord
	var n int64
	renew := func() error {
		sk.Lease = time.Now().UTC().Add(store.RequestClaim)
		if err := ApplyAt(ctx, c, j, name, version, Put(key, sk, n)); err != nil {
			return err
		}
		n++
		return nil
	}
	for {
		n, err = Get(ctx, c, j, key, &sk)
		if err != nil {
			return err
		}
		if n == 0 || sk.Retried {
			return connect.NewError(connect.CodeNotFound, "event was not skipped").WithCause(store.ErrNotSkipped)
		}
		if time.Now().Before(sk.Lease) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Millisecond):
			}
			continue
		}
		if err = renew(); connect.CodeOf(err) != connect.CodeAborted {
			break
		}
	}
	if err != nil {
		return err
	}
	err = withClaim(ctx, handler, renew)
	sk.Lease = time.Time{}
	sk.Retried = err == nil
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
	defer cancel()
	if e := ApplyAt(finish, c, j, name, version, Put(key, sk, n)); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	return ForgetSteps(ctx, c, name, pos)
}

// ForgetRetry removes a successful retry only after acknowledgement.
func ForgetRetry(ctx context.Context, c Storage, name, pos string) error {
	j, err := c.ShardOf(pos)
	if err != nil {
		return err
	}
	key := SkipKey(name, pos)
	var sk SkipRecord
	n, err := Get(ctx, c, j, key, &sk)
	if err != nil || n == 0 || !sk.Retried {
		return err
	}
	err = Apply(ctx, c, j, Delete(key, n))
	if connect.CodeOf(err) == connect.CodeAborted {
		return nil
	}
	return err
}

// StepPosition extracts the scoped event position from a recorded step.
// A retired reactor may have left effects behind after acknowledging.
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
