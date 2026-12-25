package cellstate

import (
	"net/url"
	"strings"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// DeliveryChange describes the effect of a state transaction on one
// subscriber's lane.
type DeliveryChange struct {
	Revoke     bool
	ActionSkip string
	// Settled are the entries that the skip needs.
	Settled []string
	Failed  *bool
	// BlockedUntil comes with Failed and is zero when nothing waits.
	BlockedUntil time.Time
	// Parked changes the number of parked streams. No written one is due
	// before RetryAt. It is zero when none is due.
	Parked  int
	RetryAt time.Time
	// Known tells that one of the entries was stored before.
	Known bool
}

// Lane is the part of a subscriber's lane that these changes keep.
type Lane struct {
	Effects PendingEffects `json:",omitempty"`
	Failed  bool           `json:",omitempty"`
	// BlockedUntil delays the shard, but not its parked streams.
	BlockedUntil time.Time `json:",omitzero"`
	// Parked is never less than the number of parked streams. The deletion of
	// one on FoundationDB leaves it too high. A pull corrects it when there is a
	// new event, a retry is due or a resume made all of them due. Without any
	// of these it stays too high forever. Zero means that no stream is parked.
	// Read the entries wherever another number would decide something.
	Parked int `json:",omitempty"`
	// RetryAt is zero when no parked stream is retried.
	RetryAt time.Time `json:",omitzero"`
	// ParkLimit is how many parked streams the worker with the last grant of the
	// shard allows, and FullSince since when there are as many. It is zero while
	// there are fewer.
	ParkLimit uint32    `json:",omitempty"`
	FullSince time.Time `json:",omitzero"`
	// OperatorSkips counts the events that an operator skipped and an
	// acknowledgement has passed.
	OperatorSkips uint64 `json:",omitempty"`
}

// Limited returns the lane with the limit of the worker that gets a grant.
func (l Lane) Limited(limit uint32, now time.Time) Lane {
	l.ParkLimit = limit
	return l.Filled(now)
}

// Filled returns the lane after a change of its parked streams or their limit.
func (l Lane) Filled(now time.Time) Lane {
	switch {
	case l.ParkLimit == 0 || l.Parked < int(l.ParkLimit):
		l.FullSince = time.Time{}
	case l.FullSince.IsZero():
		l.FullSince = now.UTC()
	}
	return l
}

// Ready reports whether a new event, or a retry, may be due. The parked
// streams themselves tell whether one is.
func (l Lane) Ready(unread bool, now time.Time) (fresh, retry bool) {
	return unread && !now.Before(l.BlockedUntil), l.Parked > 0 && !l.RetryAt.IsZero() && !now.Before(l.RetryAt)
}

// Apply returns the lane after the change.
func (d DeliveryChange) Apply(l Lane, now time.Time) Lane {
	if d.Failed != nil {
		l.Failed, l.BlockedUntil = *d.Failed, d.BlockedUntil
	}
	l.Parked += d.Parked
	l.RetryAt = Earlier(l.RetryAt, d.RetryAt)
	if l.Parked == 0 {
		l.RetryAt = time.Time{}
	}
	return l.Filled(now)
}

// Restart makes a lane retry everything at once, for a new generation.
func (l Lane) Restart(now time.Time) Lane {
	l.BlockedUntil = time.Time{}
	if l.Parked > 0 {
		l.RetryAt = now
	}
	return l
}

// DeliveryChanges compares the original and final states, even when a
// transaction updates the same key more than once.
func DeliveryChanges(current, next map[string]*v.StateEntry) (map[string]DeliveryChange, error) {
	var changes map[string]DeliveryChange
	for key, e := range next {
		kind, rest, _ := strings.Cut(key, "/")
		if kind != "failing" {
			continue
		}
		encoded, _, _ := strings.Cut(rest, "/")
		name, err := url.PathUnescape(encoded)
		if err != nil || name == "" || Component(name) != encoded {
			continue
		}
		if changes == nil {
			changes = make(map[string]DeliveryChange)
		}
		delta := changes[name]
		delta.Known = delta.Known || current[key].GetVersion() != 0
		var f Failure
		if e != nil {
			if err := Decode(e, &f); err != nil {
				return nil, err
			}
		}
		delta.Revoke = delta.Revoke || f.Reserved()
		if key == Failing(name) {
			failed := e != nil
			delta.Failed, delta.BlockedUntil = &failed, f.RetryAt
		} else {
			if e != nil {
				delta.Parked++
				if !f.Stopped {
					delta.RetryAt = Earlier(delta.RetryAt, f.RetryAt)
				}
			}
			if current[key].GetVersion() != 0 {
				delta.Parked--
			}
		}
		changes[name] = delta
	}
	return changes, nil
}
