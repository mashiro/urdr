package cellstate

import (
	"context"
	"crypto/rand"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
)

// Cell adds the calls about deliveries to the state of a Cell.
type Cell interface {
	Storage
	urdrv1connect.CellSubscribersServiceClient
}

// SkipStorage is what a Cell needs to keep its skipped events here.
type SkipStorage interface {
	Storage
	Passed(context.Context, *v.PassedRequest) (*v.PassedResponse, error)
}

// Skipped records an event that needs an explicit retry.
type Skipped struct {
	Position, Error string
	RecordedAt      time.Time
}

// SkipRecord keeps the skip visible to redelivery until both the original
// grant and the manual retry have completed, in either order.
type SkipRecord struct {
	Skipped
	// Claim is the last one. It holds until a retry finishes, and another may
	// take over after Lease.
	Claim   string `json:",omitempty"`
	Lease   time.Time
	Retried bool
}

// SkipKey identifies one durable skip by its scoped position.
func SkipKey(name, pos string) string { return "skipped/" + Component(name) + "/" + pos }

func (sk SkipRecord) message() *v.DeliverySkip {
	m := v.DeliverySkip_builder{Position: sk.Position, Error: sk.Error, Retried: sk.Retried}
	if !sk.RecordedAt.IsZero() {
		m.RecordedMicros = sk.RecordedAt.UnixMicro()
	}
	return m.Build()
}

// skipAt reads the record of one event. Its version is zero when there is none.
func skipAt(ctx context.Context, c Storage, name, pos string) (sk SkipRecord, j int, version int64, err error) {
	if j, err = c.ShardOf(pos); err != nil {
		return SkipRecord{}, 0, 0, err
	}
	version, err = Get(ctx, c, j, SkipKey(name, pos), &sk)
	return sk, j, version, err
}

// SkipEvent implements the call of a Cell that keeps its skips here.
func SkipEvent(ctx context.Context, c Storage, r *v.SkipEventRequest) (*v.SkipEventResponse, error) {
	if err := ValidateVersion(r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	name, pos := r.GetSubscriber(), r.GetPosition()
	j, err := c.ShardOf(pos)
	if err != nil {
		return nil, err
	}
	req := v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name}
	if r.HasGeneration() {
		// Another handler version starts a generation too.
		req.Generation = new(r.GetGeneration())
	} else {
		req.HandlerVersion = new(r.GetHandlerVersion())
	}
	for {
		sk := Skipped{Position: pos, Error: r.GetError(), RecordedAt: time.Now().UTC()}
		req.Changes = []*v.StateChange{Put(SkipKey(name, pos), sk, 0)}
		if r.GetActor() != "" {
			req.Changes = append(req.Changes, Instant(j, store.RequestSkipFailed, name, pos, r.GetActor()))
		}
		_, err := c.ApplyState(ctx, req.Build())
		if err == nil {
			return &v.SkipEventResponse{}, nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
		// Someone else skipped it, a pause began, or the database had a conflict.
		_, _, n, readErr := skipAt(ctx, c, name, pos)
		if readErr != nil {
			return nil, readErr
		}
		if n != 0 {
			return &v.SkipEventResponse{}, nil
		}
		if r.HasGeneration() {
			return nil, err
		}
	}
}

// ListSkipped implements the call of a Cell that keeps its skips here. Its
// pages are in shard and key order.
func ListSkipped(ctx context.Context, c Storage, r *v.ListSkippedRequest) (*v.ListSkippedResponse, error) {
	page := newPage(r.GetLimit())
	filtered := 0
	first, end := 0, c.Shards()
	if r.HasShard() {
		first, end = int(r.GetShard()), int(r.GetShard())+1
		if first < 0 || first >= c.Shards() {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid shard")
		}
	}
	prefix, key := SkipKey(r.GetSubscriber(), ""), ""
	if after := r.GetAfter(); after != "" {
		j, err := c.ShardOf(after)
		if err != nil {
			return nil, err
		}
		if j < first || j >= end {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position of another shard")
		}
		first, key = j, prefix+after
	}
	var out []*v.DeliverySkip
	for j := first; j < end; j++ {
		for {
			count := page.scan()
			if filtered > 0 {
				count = scanSize
			}
			entries, err := Scan(ctx, c, j, prefix, key, count)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				key = e.GetKey()
				var sk SkipRecord
				if err := Decode(e, &sk); err != nil {
					return nil, err
				}
				if sk.Retried != r.GetRetried() {
					filtered++
					continue
				}
				if !page.add(e) {
					return v.ListSkippedResponse_builder{Events: out, Next: out[len(out)-1].GetPosition()}.Build(), nil
				}
				out = append(out, sk.message())
			}
			if len(entries) < count {
				break
			}
			// Any number of entries can be of the other kind. The next call goes
			// on after them.
			if filtered >= 1000 {
				return v.ListSkippedResponse_builder{Events: out, Next: strings.TrimPrefix(key, prefix)}.Build(), nil
			}
		}
		key = ""
	}
	return v.ListSkippedResponse_builder{Events: out}.Build(), nil
}

// ReadSkipped implements the call of a Cell that keeps its skips here.
func ReadSkipped(ctx context.Context, c Storage, r *v.ReadSkippedRequest) (*v.ReadSkippedResponse, error) {
	sk, _, n, err := skipAt(ctx, c, r.GetSubscriber(), r.GetPosition())
	if err != nil {
		return nil, err
	}
	out := v.ReadSkippedResponse_builder{}
	if n != 0 {
		out.Event = sk.message()
	}
	return out.Build(), nil
}

// ClaimRetry implements the call of a Cell that keeps its skips here. The
// claim is in the record, so that a write that took effect but reported a
// conflict is recognized.
func ClaimRetry(ctx context.Context, c Storage, r *v.ClaimRetryRequest) (*v.ClaimRetryResponse, error) {
	if err := ValidateVersion(r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	name, pos, claim := r.GetSubscriber(), r.GetPosition(), r.GetClaim()
	if claim == "" {
		claim = rand.Text()
	}
	for {
		sk, j, n, err := skipAt(ctx, c, name, pos)
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		if r.GetClaim() != "" {
			if !sk.claimed(claim) {
				return nil, claimLost()
			}
		} else if n == 0 || sk.Retried {
			return nil, connect.NewError(connect.CodeNotFound, "event was not skipped")
		} else if sk.claimed(claim) {
			return v.ClaimRetryResponse_builder{Claim: claim}.Build(), nil
		} else if now.Before(sk.Lease) {
			return &v.ClaimRetryResponse{}, nil
		}
		sk.Claim, sk.Lease = claim, now.Add(store.RequestClaim)
		err = ApplyAt(ctx, c, j, name, r.GetHandlerVersion(), Put(SkipKey(name, pos), sk, n))
		if err == nil {
			return v.ClaimRetryResponse_builder{Claim: claim}.Build(), nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
	}
}

// FinishRetry implements the call of a Cell that keeps its skips here.
func FinishRetry(ctx context.Context, c Storage, r *v.FinishRetryRequest) (*v.FinishRetryResponse, error) {
	if err := ValidateVersion(r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	name, pos := r.GetSubscriber(), r.GetPosition()
	for {
		sk, j, n, err := skipAt(ctx, c, name, pos)
		if err != nil {
			return nil, err
		}
		if n == 0 && r.GetClaim() != "" && r.GetSucceeded() {
			return &v.FinishRetryResponse{}, nil // ForgetRetry came first.
		}
		if !sk.claimed(r.GetClaim()) {
			// The record keeps the claim that finished it.
			if r.GetClaim() != "" && sk.Claim == r.GetClaim() && sk.Retried == r.GetSucceeded() {
				return &v.FinishRetryResponse{}, nil
			}
			return nil, claimLost()
		}
		sk.Lease, sk.Retried = time.Time{}, r.GetSucceeded()
		err = ApplyAt(ctx, c, j, name, r.GetHandlerVersion(), Put(SkipKey(name, pos), sk, n))
		if err == nil {
			return &v.FinishRetryResponse{}, nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
	}
}

// ForgetRetry implements the call of a Cell that keeps its skips here.
func ForgetRetry(ctx context.Context, c SkipStorage, r *v.ForgetRetryRequest) (*v.ForgetRetryResponse, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	sk, j, n, err := skipAt(ctx, c, name, pos)
	if err != nil {
		return nil, err
	}
	if n == 0 || !sk.Retried {
		return &v.ForgetRetryResponse{}, nil
	}
	ack, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: pos}.Build())
	if err != nil {
		return nil, err
	}
	if ack.GetPassed() {
		// A conflict means that another worker removed it.
		err = Apply(ctx, c, j, Delete(SkipKey(name, pos), n))
		if err != nil && connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
	}
	return &v.ForgetRetryResponse{}, nil
}

// claimed reports whether claim is the current one of the record.
func (sk SkipRecord) claimed(claim string) bool {
	return claim != "" && claim == sk.Claim && !sk.Lease.IsZero()
}

func claimLost() error { return connect.NewError(connect.CodeAborted, "retry claim lost") }

// Retry claims one skipped event across all workers and operator clients.
// Only a worker at the subscriber's handler version may claim it.
func Retry(ctx context.Context, c Cell, name string, version uint64, pos string, handler func(context.Context) error) error {
	claim := ""
	renew := func() error {
		res, err := c.ClaimRetry(ctx, v.ClaimRetryRequest_builder{Subscriber: name, Position: pos, HandlerVersion: version, Claim: claim}.Build())
		if err == nil {
			claim = res.GetClaim()
		}
		return err
	}
	for {
		err := renew()
		if connect.CodeOf(err) == connect.CodeNotFound {
			return connect.NewError(connect.CodeNotFound, "event was not skipped").WithCause(store.ErrNotSkipped)
		}
		if err != nil {
			return err
		}
		if claim != "" {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}
	err := withClaim(ctx, handler, renew)
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
	defer cancel()
	if _, e := c.FinishRetry(finish, v.FinishRetryRequest_builder{Subscriber: name, Position: pos, HandlerVersion: version, Claim: claim, Succeeded: err == nil}.Build()); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	return ForgetSteps(ctx, c, name, pos)
}
