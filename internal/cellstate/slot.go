package cellstate

import (
	"cmp"
	"slices"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Slot is a place of a parked stream in the index that a Cell keeps for each subscriber
// and shard. A Cell stores the slots in the order of their fields. Then the first ones of
// a group are the next to retry, however many streams wait.
//
// The group "" has every stream with the time at which anybody may retry it, also those
// for which that is only the next generation. Every other group has the ones that wait
// for a worker which knows an event, by the name of the event.
type Slot struct {
	Group string
	// Generation is of the last failure. A resume starts a new one, in which all the
	// streams of the former ones are due. It is zero in the other groups.
	Generation uint64
	At         time.Time
	Stream     store.StreamRef
}

// never is the time of a stream that nobody retries at a time in its generation. Those
// that have waited longest come first.
func never(since time.Time) time.Time { return since.AddDate(7000, 0, 0) }

// reservedGroup has the streams about which an operator decides. No event has this name,
// so nobody retries them.
const reservedGroup = "!"

// slots returns the places of a parked stream.
func (f Failure) slots() []Slot {
	if f.Reserved() {
		return []Slot{{Group: reservedGroup, At: f.Since.UTC().Truncate(time.Microsecond), Stream: f.Stream}}
	}
	at := f.RetryAt
	if f.Stopped || at.IsZero() {
		at = never(f.Since)
	}
	slots := []Slot{{Generation: f.Generation, At: at.UTC().Truncate(time.Microsecond), Stream: f.Stream}}
	if needs := f.needs(); needs != "" {
		slots = append(slots, Slot{Group: needs, At: f.Since.UTC().Truncate(time.Microsecond), Stream: f.Stream})
	}
	return slots
}

// Compare orders the slots of the index.
func (s Slot) Compare(o Slot) int {
	return cmp.Or(cmp.Compare(s.Group, o.Group), cmp.Compare(s.Generation, o.Generation), s.At.Compare(o.At),
		cmp.Compare(s.Stream.Type, o.Stream.Type), cmp.Compare(s.Stream.ID, o.Stream.ID))
}

// Due tells whether a worker may take the stream now. The ones that wait for a worker
// which knows an event are due for every such worker.
func (s Slot) Due(generation uint64, now time.Time) bool {
	return s.Group != "" || s.Generation < generation || !now.Before(s.At)
}

// RetryAt is Lane.RetryAt for the first slot of the group "", or nil without one.
func RetryAt(first *Slot, generation uint64, now time.Time) time.Time {
	switch {
	case first == nil:
		return time.Time{}
	case first.Generation < generation:
		return now
	}
	return first.At
}

const (
	// MaxRetries bounds the streams that one grant retries, for each group.
	MaxRetries = 32
	// maxRetryNames bounds the names of these streams, which the lane keeps.
	maxRetryNames = 32 << 10
)

// Retry chooses the streams that a grant retries, by the first slots of each group that
// the worker can take. Each call of first gets up to n of them, in order.
func Retry(knows []string, generation uint64, now time.Time, first func(group string, n int) ([]Slot, error)) ([]store.StreamRef, error) {
	var out []store.StreamRef
	seen, names := map[store.StreamRef]bool{}, 0
	for _, group := range append([]string{""}, knows...) {
		slots, err := first(group, MaxRetries)
		if err != nil {
			return nil, err
		}
		for _, s := range slots {
			if !s.Due(generation, now) {
				break
			}
			if names += len(s.Stream.Type) + len(s.Stream.ID); names > maxRetryNames && len(out) > 0 {
				return out, nil
			}
			if !seen[s.Stream] {
				seen[s.Stream] = true
				out = append(out, s.Stream)
			}
		}
	}
	return out, nil
}

// PageStreams returns the streams of a page of events, each once.
func PageStreams(records []*v.ClusterRecord) []store.StreamRef {
	var out []store.StreamRef
	seen := map[store.StreamRef]bool{}
	for _, rec := range records {
		if ref := recordStream(rec); rec.HasEvent() && !seen[ref] {
			seen[ref] = true
			out = append(out, ref)
		}
	}
	return out
}

// Has tells whether the slot is of one of these streams.
func (s Slot) Has(streams []store.StreamRef) bool { return slices.Contains(streams, s.Stream) }

// Index holds the slots of a lane in order, for a Cell that keeps them in memory.
type Index []Slot

// Change returns the index after a change of the lane.
func (x Index) Change(d DeliveryChange) Index {
	x = slices.Clone(x)
	for _, s := range d.Drop {
		if i, ok := slices.BinarySearchFunc(x, s, Slot.Compare); ok {
			x = slices.Delete(x, i, i+1)
		}
	}
	for _, s := range d.Add {
		if i, ok := slices.BinarySearchFunc(x, s, Slot.Compare); !ok {
			x = slices.Insert(x, i, s)
		}
	}
	return x
}

// First returns up to n slots of a group.
func (x Index) First(group string, n int) ([]Slot, error) {
	i, _ := slices.BinarySearchFunc(x, Slot{Group: group}, Slot.Compare)
	end := i
	for end < len(x) && end-i < n && x[end].Group == group {
		end++
	}
	return x[i:end], nil
}

// RetryAt returns Lane.RetryAt.
func (x Index) RetryAt(generation uint64, now time.Time) time.Time {
	if len(x) == 0 || x[0].Group != "" {
		return time.Time{}
	}
	return RetryAt(&x[0], generation, now)
}

// Streams returns the first n streams of the index, each once.
func (x Index) Streams(n int) []store.StreamRef {
	var out []store.StreamRef
	seen := map[store.StreamRef]bool{}
	for _, s := range x {
		if len(out) == n {
			break
		}
		if !seen[s.Stream] {
			seen[s.Stream] = true
			out = append(out, s.Stream)
		}
	}
	return out
}
