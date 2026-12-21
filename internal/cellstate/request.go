package cellstate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Operation keeps a request's opaque position and worker claim.
type Operation struct {
	store.Request
	Position string
	Claim    time.Time
	Claims   int
}

// The low ten bits identify one of up to 1024 shards. Conditional creation
// rejects a clock collision without overwriting another operator's entry.
func operation(j int, kind store.RequestKind, name, pos, actor string) Operation {
	now := time.Now().UTC()
	id := uint64(now.UnixNano())&^1023 | uint64(j)
	return Operation{Request: store.Request{ID: id, Kind: kind, Name: name, Actor: actor, RequestedAt: now}, Position: pos}
}

func requestKey(id uint64) string                        { return fmt.Sprintf("request/%020d/%020d", id>>10, id) }
func (op Operation) shard() int                          { return int(op.ID & 1023) }
func (op Operation) change(version int64) *v.StateChange { return Put(requestKey(op.ID), op, version) }

// Instant records a successful operation in the transaction that performed it.
func Instant(j int, kind store.RequestKind, name, pos, actor string) *v.StateChange {
	op := operation(j, kind, name, pos, actor)
	op.State = store.RequestSucceeded
	op.FinishedAt = op.RequestedAt
	return op.change(0)
}

// GenerationKey identifies the sole invalidation marker on shard zero.
func GenerationKey(name string) string { return "generation/" + Component(name) }

// Control changes the failure generation and writes the audit record together.
func Control(name, actor string, paused bool) *v.ApplyStateRequest {
	kind := store.RequestResume
	if paused {
		kind = store.RequestPause
	}
	return v.ApplyStateRequest_builder{Changes: []*v.StateChange{
		Put(GenerationKey(name), paused, Any),
		Instant(0, kind, name, "", actor),
	}}.Build()
}

// Snapshot includes a subscriber's control state in a read of its shard.
func Snapshot(entries []*v.StateEntry, marker *v.StateEntry) (*v.GetStateResponse, error) {
	out := v.GetStateResponse_builder{Entries: entries, Generation: marker.GetVersion()}
	if marker.GetVersion() > 0 {
		if err := Decode(marker, &out.Paused); err != nil {
			return nil, err
		}
	}
	return out.Build(), nil
}

// CheckGeneration prevents stale failure and skip decisions after a pause.
func CheckGeneration(marker *v.StateEntry, want uint64) error {
	res, err := Snapshot(nil, marker)
	if err != nil {
		return err
	}
	if res.GetGeneration() != want || res.GetPaused() {
		return connect.NewError(connect.CodeAborted, "subscriber generation changed or paused")
	}
	return nil
}

// Requests lists matching requests newest first.
func Requests(ctx context.Context, c Storage, f store.RequestFilter) ([]Operation, error) {
	var out []Operation
	for j := range c.Shards() {
		err := Walk(ctx, c, j, "request/", func(e *v.StateEntry) error {
			var op Operation
			if err := Decode(e, &op); err != nil {
				return err
			}
			if f.Name != "" && f.Name != op.Name || f.Before != 0 && op.ID >= f.Before || f.Open && op.State != store.RequestPending && op.State != store.RequestRunning {
				return nil
			}
			out = append(out, op)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(out, func(a, b Operation) int { return cmp.Compare(b.ID, a.ID) })
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

func (op Operation) pending() string { return fmt.Sprintf("pending/%020d", op.ID) }

// EnqueueRetry submits work for a running process with the named reactor.
func EnqueueRetry(ctx context.Context, c Storage, name, pos, actor string) (uint64, error) {
	j, err := c.ShardOf(pos)
	if err != nil {
		return 0, err
	}
	var sk SkipRecord
	n, err := Get(ctx, c, j, SkipKey(name, pos), &sk)
	if err != nil {
		return 0, err
	}
	if n == 0 || sk.Retried {
		return 0, connect.Errorf(connect.CodeNotFound, "%s did not skip event %s", name, pos)
	}
	op := operation(j, store.RequestRetry, name, pos, actor)
	return op.ID, Apply(ctx, c, j, op.change(0), Put(op.pending(), op.ID, 0))
}

// Request looks up one operation and its current version.
func Request(ctx context.Context, c Storage, id uint64) (Operation, int64, error) {
	var op Operation
	if id == 0 {
		return op, 0, connect.NewError(connect.CodeInvalidArgument, "request id required")
	}
	j := int(id & 1023)
	if j < c.Shards() {
		n, err := Get(ctx, c, j, requestKey(id), &op)
		if err != nil || n != 0 {
			return op, n, err
		}
	}
	return op, 0, connect.Errorf(connect.CodeNotFound, "no request has the id %d", id)
}

func (op Operation) finish(ctx context.Context, c Storage, n int64, state store.RequestState, msg string) error {
	op.State, op.FinishedAt, op.Error = state, time.Now().UTC(), msg
	return Apply(ctx, c, op.shard(), op.change(n), Delete(op.pending(), Any))
}

// CancelRequest withdraws a request before any worker claims it.
func CancelRequest(ctx context.Context, c Storage, id uint64) error {
	op, n, err := Request(ctx, c, id)
	if err != nil {
		return err
	}
	if op.State != store.RequestPending {
		return connect.Errorf(connect.CodeFailedPrecondition, "request %d is not pending", id)
	}
	return op.finish(ctx, c, n, store.RequestCanceled, "")
}

// Claim scans only unfinished requests. The version fences a worker whose
// claim expired and was reclaimed, including across process restarts.
func Claim(ctx context.Context, c Storage, j int, accept func(string) bool) (Operation, int64, error) {
	var claimed Operation
	var version int64
	done := errors.New("claimed request")
	err := walk(ctx, c, j, "pending/", "requests", func(e *v.StateEntry) error {
		var id uint64
		if err := Decode(e, &id); err != nil {
			return err
		}
		op, n, err := Request(ctx, c, id)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if op.State == store.RequestRunning && now.Before(op.Claim) {
			return nil
		}
		if op.State != store.RequestPending && op.State != store.RequestRunning {
			return nil
		}
		if op.Claims >= store.RequestClaims || now.Sub(op.RequestedAt) >= store.RequestExpiry {
			return op.finish(ctx, c, n, store.RequestExpired, "")
		}
		if !accept(op.Name) {
			return nil
		}
		op.State = store.RequestRunning
		op.Claims++
		op.Claim = now.Add(store.RequestClaim)
		if err := Apply(ctx, c, j, op.change(n)); err != nil {
			return err
		}
		claimed, version = op, n+1
		return done
	})
	if errors.Is(err, done) {
		err = nil
	}
	return claimed, version, err
}

// Execute keeps the claim alive until the handler returns. Loss of the
// claim cancels the handler and leaves completion to the next claimant.
func (op Operation) Execute(ctx context.Context, c Storage, n int64, handler func(context.Context) error) error {
	err := withClaim(ctx, handler, func() error {
		op.Claim = time.Now().UTC().Add(store.RequestClaim)
		if err := Apply(ctx, c, op.shard(), op.change(n)); err != nil {
			return err
		}
		n++
		return nil
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return op.finish(ctx, c, n, store.RequestFailed, err.Error())
	}
	return op.finish(ctx, c, n, store.RequestSucceeded, "")
}

func withClaim(ctx context.Context, handler func(context.Context) error, extend func() error) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- handler(run) }()
	ticker := time.NewTicker(store.RequestClaim / 3)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-ticker.C:
			if err := extend(); err != nil {
				cancel()
				return errors.Join(err, <-done)
			}
		}
	}
}
