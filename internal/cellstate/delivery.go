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
func Delivery(grant *v.PullResponse, generation uint64, failure *v.StateEntry, skipped func(string) bool) *v.PullDeliveryResponse {
	d := v.PullDeliveryResponse_builder{Grant: grant, Generation: generation, Failure: failure}
	if skipped != nil {
		for i, rec := range grant.GetRecords() {
			if skipped(rec.GetPosition()) {
				d.Skipped = append(d.Skipped, uint32(i))
			}
		}
	}
	return d.Build()
}

// Failure is a subscriber's current failure on one shard.
type Failure struct {
	Generation       uint64
	Position, Error  string
	Since, UpdatedAt time.Time
}

// Skipped records an event that needs an explicit retry.
type Skipped struct {
	Position, Error string
	RecordedAt      time.Time
}

// Failing is the single active failure key of this subscriber on a shard.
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

// FailureAt reads the named failure, or the first failing shard when
// the operator did not supply a position.
func FailureAt(ctx context.Context, c Storage, name, pos string) (Failure, int, int64, error) {
	first, end := 0, c.Shards()
	if pos != "" {
		j, err := c.ShardOf(pos)
		if err != nil {
			return Failure{}, 0, 0, err
		}
		first, end = j, j+1
	}
	for j := first; j < end; j++ {
		var f Failure
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Subscriber: name, Keys: []string{Failing(name)}}.Build())
		if err != nil {
			return Failure{}, 0, 0, err
		}
		if res.GetPaused() {
			break
		}
		if len(res.GetEntries()) != 1 {
			return Failure{}, 0, 0, connect.NewError(connect.CodeDataLoss, "incomplete failure read")
		}
		e := res.GetEntries()[0]
		n := int64(e.GetVersion())
		if n == 0 {
			continue
		}
		if err := Decode(e, &f); err != nil {
			return Failure{}, 0, 0, err
		}
		if f.Generation == res.GetGeneration() && (pos == "" || f.Position == pos) {
			return f, j, n, nil
		}
	}
	return Failure{}, 0, 0, connect.Errorf(connect.CodeFailedPrecondition, "%s is not failing at that position", name)
}

// SkipFailed moves the current failure to the skip list in one transaction.
func SkipFailed(ctx context.Context, c Storage, name, pos, actor string) (string, error) {
	for {
		f, j, version, err := FailureAt(ctx, c, name, pos)
		if err != nil {
			return "", err
		}
		sk := Skipped{Position: f.Position, Error: f.Error, RecordedAt: time.Now().UTC()}
		_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name, Generation: &f.Generation, Changes: []*v.StateChange{Delete(Failing(name), version), Put(SkipKey(name, f.Position), sk, 0), Instant(j, store.RequestSkipFailed, name, f.Position, actor)}}.Build())
		if connect.CodeOf(err) != connect.CodeAborted {
			return f.Position, err
		}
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
