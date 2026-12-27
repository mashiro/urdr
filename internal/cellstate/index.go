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
	Failed     *bool
	// BlockedUntil comes with Failed and is zero when nothing waits.
	BlockedUntil time.Time
	// Parked changes the number of parked streams. No written one is due
	// before RetryAt. It is zero when none is due.
	Parked  int
	RetryAt time.Time
	// LaterAt is RetryAt of the streams that wait for a later release, and
	// BlockedLater tells that the shard does.
	LaterAt      time.Time
	BlockedLater bool
	// Known tells that one of the entries was stored before.
	Known bool
}

// Lane is the part of a subscriber's lane that these changes keep.
type Lane struct {
	Effects PendingEffects `json:",omitempty"`
	Failed  bool           `json:",omitempty"`
	// BlockedUntil delays the shard, but not its parked streams.
	BlockedUntil time.Time `json:",omitzero"`
	// BlockedLater tells that the shard waits for a worker of a later release.
	BlockedLater bool `json:",omitempty"`
	// Parked is never less than the number of parked streams. The deletion of
	// one on FoundationDB leaves it too high. A pull corrects it when there is a
	// new event, a retry is due or a resume made all of them due. Without any
	// of these it stays too high forever. Zero means that no stream is parked.
	// Read the entries wherever another number would decide something.
	Parked int `json:",omitempty"`
	// RetryAt is zero when no parked stream is retried.
	RetryAt time.Time `json:",omitzero"`
	// LaterAt is RetryAt of the streams that wait for a worker of a later release.
	LaterAt time.Time `json:",omitzero"`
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

// Ready reports whether a new event, or a retry, may be due for a worker. The
// parked streams themselves tell whether one is.
func (l Lane) Ready(unread bool, now time.Time, behind bool) (fresh, retry bool) {
	blocked, later := l.BlockedUntil, l.LaterAt
	if l.BlockedLater {
		blocked = blocked.Add(LaterGrace(behind))
	}
	if !later.IsZero() {
		later = later.Add(LaterGrace(behind))
	}
	at := Earlier(l.RetryAt, later)
	return unread && !now.Before(blocked), l.Parked > 0 && !at.IsZero() && !now.Before(at)
}

// Apply returns the lane after the change.
func (d DeliveryChange) Apply(l Lane, now time.Time) Lane {
	if d.Failed != nil {
		l.Failed, l.BlockedUntil, l.BlockedLater = *d.Failed, d.BlockedUntil, d.BlockedLater
	}
	l.Parked += d.Parked
	l.RetryAt, l.LaterAt = Earlier(l.RetryAt, d.RetryAt), Earlier(l.LaterAt, d.LaterAt)
	if l.Parked == 0 {
		l.RetryAt, l.LaterAt = time.Time{}, time.Time{}
	}
	return l.Filled(now)
}

// Restart makes a lane retry everything at once, for a new generation.
func (l Lane) Restart(now time.Time) Lane {
	l.BlockedUntil, l.BlockedLater, l.LaterAt = time.Time{}, false, time.Time{}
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
			delta.Failed, delta.BlockedUntil, delta.BlockedLater = &failed, f.RetryAt, f.waitsForLater()
		} else {
			if e != nil {
				delta.Parked++
				switch {
				case f.Stopped:
				case f.waitsForLater():
					delta.LaterAt = Earlier(delta.LaterAt, f.RetryAt)
				default:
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
