package cellstate

import (
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// DeliveryChange describes the effect of a state transaction on one
// subscriber's lane.
type DeliveryChange struct {
	Revoke     bool
	ActionSkip string
	Failed     *bool
	// BlockedUntil and BlockedNeeds come with Failed. See Lane.
	BlockedUntil time.Time
	BlockedNeeds string
	// Parked changes the number of parked streams.
	Parked int
	// Needs changes how many of them wait for a worker that knows an event.
	Needs map[string]int
	// Drop and Add change the index of the parked streams. Drop comes first.
	Drop, Add []Slot
	// Damaged are parked streams whose entry goes away and cannot be read. The Cell looks
	// for their slots and calls Repair.
	Damaged []store.StreamRef
	// Known tells that one of the entries was stored before.
	Known bool
}

// Reindex tells whether the first stream to retry can be another one now
// (Lane.RetryAt).
func (d DeliveryChange) Reindex() bool { return len(d.Drop) > 0 || len(d.Add) > 0 }

// Lane is the part of a subscriber's lane that these changes keep.
type Lane struct {
	Effects PendingEffects `json:",omitempty"`
	Failed  bool           `json:",omitempty"`
	// BlockedUntil delays the shard, but not its parked streams.
	BlockedUntil time.Time `json:",omitzero"`
	// BlockedNeeds names the event for which the shard waits. A worker that knows it
	// goes on at once, and any other one after BlockedUntil, or never if that is zero.
	BlockedNeeds string `json:",omitempty"`
	// Parked is the number of parked streams. On FoundationDB the deletion of one
	// counts it apart from the lane, and the next pull that reads one takes it off.
	Parked int `json:",omitempty"`
	// Needs counts the ones among Parked that wait for a worker that knows an event, by
	// the name of the event (ParkedEvent.needs). They do not count for ParkLimit,
	// because no other event of the lane waits for the same reason, and the worker with
	// the lane can do nothing about them.
	Needs map[string]int `json:",omitempty"`
	// RetryAt is when the first of the other parked streams is due, or zero without one.
	RetryAt time.Time `json:",omitzero"`
	// ParkLimit is how many counted streams the worker with the last grant of the
	// shard allows, and FullSince since when there are as many. It is zero while
	// there are fewer.
	ParkLimit uint32    `json:",omitempty"`
	FullSince time.Time `json:",omitzero"`
	// OperatorSkips counts the events that an operator skipped and an
	// acknowledgement has passed.
	OperatorSkips uint64 `json:",omitempty"`
}

// Counted returns how many parked streams count for the limit.
func (l Lane) Counted() int {
	n := l.Parked
	for _, waiting := range l.Needs {
		n -= waiting
	}
	return max(0, n)
}

// Known returns those of the events that something on the lane waits for.
func (l Lane) Known(knows []string) []string {
	return slices.DeleteFunc(slices.Clone(knows), func(name string) bool { return l.Needs[name] == 0 })
}

// Unmet adds the events that something on the lane waits for and that are not in knows.
func (l Lane) Unmet(needs map[string]bool, knows []string) {
	for name := range l.Needs {
		if !slices.Contains(knows, name) {
			needs[name] = true
		}
	}
	if l.BlockedNeeds != "" && !slices.Contains(knows, l.BlockedNeeds) {
		needs[l.BlockedNeeds] = true
	}
}

// Limited returns the lane with the limit of the worker that gets a grant.
func (l Lane) Limited(limit uint32, now time.Time) Lane {
	l.ParkLimit = limit
	return l.Filled(now)
}

// Filled returns the lane after a change of its parked streams or their limit.
func (l Lane) Filled(now time.Time) Lane {
	switch {
	case l.ParkLimit == 0 || l.Counted() < int(l.ParkLimit):
		l.FullSince = time.Time{}
	case l.FullSince.IsZero():
		l.FullSince = now.UTC()
	}
	return l
}

// Ready reports whether a new event, or a retry, may be due for a worker that knows
// these events. The index of the parked streams tells whether a retry is.
func (l Lane) Ready(unread bool, now time.Time, knows []string) (fresh, retry bool) {
	blocked := now.Before(l.BlockedUntil)
	if l.BlockedNeeds != "" {
		blocked = !slices.Contains(knows, l.BlockedNeeds) && (blocked || l.BlockedUntil.IsZero())
	}
	retry = l.Parked > 0 && !l.RetryAt.IsZero() && !now.Before(l.RetryAt)
	for _, name := range knows {
		retry = retry || l.Needs[name] > 0
	}
	return unread && !blocked, retry
}

// Apply returns the lane after the change. The Cell sets RetryAt from the index.
func (d DeliveryChange) Apply(l Lane, now time.Time) Lane {
	if d.Failed != nil {
		l.Failed, l.BlockedUntil, l.BlockedNeeds = *d.Failed, d.BlockedUntil, d.BlockedNeeds
	}
	l.Parked += d.Parked
	l.Needs = Counted(l.Needs, d.Needs)
	return l.Filled(now)
}

// Counted returns the counts after a change. It leaves out what is zero.
func Counted(counts, change map[string]int) map[string]int {
	out := maps.Clone(counts)
	for name, n := range change {
		if out == nil {
			out = map[string]int{}
		}
		if out[name] += n; out[name] <= 0 {
			delete(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Restart makes a lane retry everything at once, for a new generation.
func (l Lane) Restart(now time.Time) Lane {
	l.BlockedUntil, l.BlockedNeeds = time.Time{}, ""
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
			delta.Failed, delta.BlockedUntil, delta.BlockedNeeds = &failed, f.RetryAt, f.needs()
		} else {
			if e != nil {
				delta.park(f, 1)
				delta.Add = append(delta.Add, f.slots()...)
			}
			if current[key].GetVersion() != 0 {
				var old Failure
				err := Decode(current[key], &old)
				ref, ok := parkedStream(rest)
				switch {
				case err == nil:
					delta.park(old, -1)
					delta.Drop = append(delta.Drop, old.slots()...)
				case e == nil && ok:
					delta.Damaged = append(delta.Damaged, ref)
				default:
					return nil, err
				}
			}
		}
		changes[name] = delta
	}
	return changes, nil
}

// parkedStream reads a ParkedKey without its root.
func parkedStream(key string) (ref store.StreamRef, ok bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return ref, false
	}
	return store.StreamRef{Type: ComponentValue(parts[1]), ID: ComponentValue(parts[2])}, true
}

// Repair completes the change for the streams of Damaged with their slots.
func (d *DeliveryChange) Repair(slots []Slot) {
	d.Drop = append(d.Drop, slots...)
	d.Parked -= len(d.Damaged)
	for _, s := range slots {
		if s.Group != "" && s.Group != reservedGroup {
			if d.Needs == nil {
				d.Needs = map[string]int{}
			}
			d.Needs[s.Group]--
		}
	}
}

func (d *DeliveryChange) park(f Failure, n int) {
	d.Parked += n
	if needs := f.needs(); needs != "" {
		if d.Needs == nil {
			d.Needs = map[string]int{}
		}
		d.Needs[needs] += n
	}
}
