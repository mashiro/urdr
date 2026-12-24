package cellstate

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/recovery"
)

// ErrUnclaimed means the operation was closed without pinning a failure.
var ErrUnclaimed = connect.NewError(connect.CodeFailedPrecondition, "the failed position is unavailable for this omission")

// Omission identifies one operator request, including the generation bound
// into the subscriber's contract. The history outlives the failure itself.
type Omission struct {
	Skip                        recovery.ViewSkip
	Subscriber, Contract, Actor string
}

type omissionRecord struct {
	Omission
	Result    recovery.SkipResult
	Cancelled bool
	Stopped   bool
	RetryAt   time.Time
}

// Outcome reads the failure-side decision when an earlier attempt already
// released its reservation. A late retry may never pin the failure again.
func (o Omission) Outcome(ctx context.Context, c Storage) (recovery.SkipResult, error) {
	j, err := c.ShardOf(o.Skip.Position)
	if err != nil {
		return "", err
	}
	var prior omissionRecord
	n, err := Get(ctx, c, j, "omission/"+Component(o.Skip.Operation), &prior)
	if err != nil {
		return "", err
	}
	if n == 0 || prior.Omission != o || prior.Cancelled {
		return "", connect.NewError(connect.CodeAlreadyExists, "the omission operation ended without this request")
	}
	if prior.Result != recovery.Applied && prior.Result != recovery.Omitted {
		return "", connect.NewError(connect.CodeDataLoss, "released omission has no decision")
	}
	return prior.Result, nil
}

// ReleaseConflict restores the retry policy only when the ledger guarantees
// this operation ID was permanently assigned to another request.
func (o Omission) ReleaseConflict(ctx context.Context, c Storage) error {
	_, err := o.change(ctx, c, "", true)
	return err
}

// Change reserves a failure or replaces the reservation with a durable
// skip. Both writes compare the failure version, the operator record, the
// contract and the subscriber generation in the transaction that updates
// the lane. Repeating either call after completion returns the final result.
func (o Omission) Change(ctx context.Context, c Storage, result recovery.SkipResult) (recovery.SkipResult, error) {
	return o.change(ctx, c, result, false)
}

func (o Omission) change(ctx context.Context, c Storage, result recovery.SkipResult, conflict bool) (recovery.SkipResult, error) {
	pos := o.Skip.Position
	j, err := c.ShardOf(pos)
	if err != nil {
		return "", err
	}
	key := "omission/" + Component(o.Skip.Operation)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		var prior omissionRecord
		n, err := Get(ctx, c, j, key, &prior)
		if err != nil {
			return "", err
		}
		if n > 0 {
			if prior.Omission != o {
				return "", connect.NewError(connect.CodeAlreadyExists, "the operation belongs to another omission")
			}
			if prior.Cancelled {
				if conflict {
					return "", nil
				}
				return "", ErrUnclaimed
			}
			if prior.Result != recovery.Preparing {
				if result != recovery.Preparing && prior.Result != result {
					return "", connect.NewError(connect.CodeDataLoss, "conflicting omission results")
				}
				return prior.Result, nil
			}
		}
		if conflict && n == 0 {
			return "", nil
		}
		f, _, entry, paused, err := failureAt(ctx, c, o.Subscriber, pos, true)
		if err != nil {
			return "", err
		}
		if paused || entry == nil || f.Reserved() && f.Reservation != o.Skip.Operation {
			if n == 0 && result == recovery.Preparing {
				// Permanently close the operation before giving up the View
				// reservation. A concurrent retry must lose this same CAS.
				cancel := omissionRecord{Omission: o, Cancelled: true}
				_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), SourceEpoch: o.Skip.Epoch, Changes: []*v.StateChange{Put(key, cancel, 0)}}.Build())
				if connect.CodeOf(err) == connect.CodeAborted {
					continue
				}
				if err != nil {
					return "", err
				}
				return "", ErrUnclaimed
			}
			// A concurrent completion can remove the failure between these reads.
			if current, err := Get(ctx, c, j, key, nil); err != nil {
				return "", err
			} else if n != current {
				continue
			}
			return "", connect.NewError(connect.CodeFailedPrecondition, "the failed position is unavailable for this omission")
		}
		record := omissionRecord{Omission: o, Result: result}
		var changes []*v.StateChange
		switch {
		case conflict:
			if !f.Reserved() {
				return "", connect.NewError(connect.CodeDataLoss, "the reserved position was lost")
			}
			f.Reservation, f.Stopped, f.RetryAt = "", prior.Stopped, prior.RetryAt
			record.Cancelled = true
		case result == recovery.Preparing:
			if n > 0 {
				if !f.Reserved() {
					return "", connect.NewError(connect.CodeDataLoss, "the reserved position was lost")
				}
				return result, nil
			}
			record.Stopped, record.RetryAt = f.Stopped, f.RetryAt
			f.Reservation = o.Skip.Operation
			f.Stopped = true
			f.RetryAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
		default:
			if n == 0 || !f.Reserved() || (result != recovery.Applied && result != recovery.Omitted) {
				return "", connect.NewError(connect.CodeFailedPrecondition, "missing omission reservation or result")
			}
			audit := skipRequest(j, o.Subscriber, f, o.Actor)
			audit.Operation = o.Skip.Operation
			if result == recovery.Applied {
				audit.Kind = RequestViewApplied
			}
			changes = append(changes, audit.records()...)
			f.Reservation = ""
			f.Skipped = append(f.Skipped, pos)
			if result == recovery.Omitted {
				f.ByOperator = append(f.ByOperator, pos)
			}
			f.Stopped = false
			f.RetryAt = f.UpdatedAt
		}
		changes = append(changes, Put(key, record, n))
		changes = append(changes, Put(entry.GetKey(), f, int64(entry.GetVersion())))
		_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: o.Subscriber, Generation: &f.Generation, SourceEpoch: o.Skip.Epoch, OmissionContract: o.Contract, Changes: changes}.Build())
		if connect.CodeOf(err) != connect.CodeAborted {
			return result, err
		}
	}
}
