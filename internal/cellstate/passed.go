package cellstate

import (
	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

// InheritedKey names the entry of a stream that was parked by the subscriber
// that this one started from. It stays after the stream catches up, because it
// says which events before the start this subscriber gets.
func InheritedKey(name string, ref store.StreamRef) string {
	return InheritedRoot(name) + Component(ref.Type) + "/" + Component(ref.ID)
}

// InheritedRoot groups the streams that a subscriber took over parked on one
// shard.
func InheritedRoot(name string) string { return "inherited/" + Component(name) + "/" }

// Inherited is the first version that the subscriber gets of a stream.
type Inherited struct{ First uint64 }

// Reached is what a Cell reads, all at one time, about a subscriber and the
// events that one command wrote to one stream.
type Reached struct {
	// Started is false until the subscriber has a place in the log.
	Started bool
	// BeforeStart reports that the first of the events is not after the
	// position that the subscriber started from.
	BeforeStart bool
	// Acknowledged reports that the checkpoint is not before the last one.
	Acknowledged bool
	// Parked and Inherited are the entries of the stream, or nil.
	Parked, Inherited *v.StateEntry
}

// PassedStatus combines what a Cell read for every range of a token. An event
// that the subscriber never gets decides before one that it still waits for.
func PassedStatus(ranges []commandtoken.Range, reached []Reached) (*v.PassedResponse, error) {
	status := v.PassedResponse_STATUS_PASSED
	written := make([]*v.WrittenRange, 0, len(ranges))
	if len(ranges) == 0 {
		status = v.PassedResponse_STATUS_NO_WRITES
	}
	for i, r := range ranges {
		written = append(written, v.WrittenRange_builder{StreamType: r.Stream.Type, StreamId: r.Stream.ID, FirstVersion: r.First, LastVersion: r.Last}.Build())
		one, err := reached[i].status(r)
		if err != nil {
			return nil, err
		}
		if one == v.PassedResponse_STATUS_OUT_OF_RANGE || status == v.PassedResponse_STATUS_PASSED {
			status = one
		}
	}
	return v.PassedResponse_builder{Status: status, Written: written}.Build(), nil
}

func (r Reached) status(events commandtoken.Range) (v.PassedResponse_Status, error) {
	if !r.Started {
		return v.PassedResponse_STATUS_WAITING, nil
	}
	// The later events of the range have later positions and versions, so the
	// first one decides for all of them.
	if r.BeforeStart {
		var in Inherited
		if r.Inherited.GetVersion() != 0 {
			if err := Decode(r.Inherited, &in); err != nil {
				return 0, err
			}
			if in.First == 0 {
				return 0, connect.NewError(connect.CodeDataLoss, "invalid inherited stream")
			}
		}
		if in.First == 0 || events.First < in.First {
			return v.PassedResponse_STATUS_OUT_OF_RANGE, nil
		}
	}
	if !r.Acknowledged {
		return v.PassedResponse_STATUS_WAITING, nil
	}
	if r.Parked.GetVersion() != 0 {
		parks, err := ReadParks([]*v.StateEntry{r.Parked})
		if err != nil {
			return 0, err
		}
		if next := parks.Next(events.Stream); next != 0 && next <= events.Last {
			return v.PassedResponse_STATUS_WAITING, nil
		}
	}
	return v.PassedResponse_STATUS_PASSED, nil
}
