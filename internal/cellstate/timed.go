package cellstate

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// StreamMark says what a stream allows. The transaction of every command reads
// it, and so does every one that schedules a command on the stream.
type StreamMark int

const (
	// StreamOpen allows commands.
	StreamOpen StreamMark = iota
	// StreamClosed allows none until an erasure of the stream is aborted.
	StreamClosed
	// StreamErased is deleted for every reader but the ones that finish the
	// erasure. Its events can still be there.
	StreamErased
)

// timedPrefix starts the index of the scheduled commands by stream. An entry is
// on the shard of the stream from the reservation of the command until it was
// decided, so that an erasure finds in one place what the stream still has to
// do. It is not below TimerPrefix, whose entries are on the shard of the timer.
const timedPrefix = "timed/"

// TimedPrefix starts the entries of the scheduled commands of a stream: those
// that run on it, and those that one of its events scheduled.
func TimedPrefix(ref store.StreamRef) string {
	return timedPrefix + Component(ref.Type) + "/" + Component(ref.ID) + "/"
}

// timed is the value of an entry. Its key has the operation.
type timed struct{ Timer store.TimerName }

// TimedCommand decodes an entry below TimedPrefix.
func TimedCommand(ref store.StreamRef, e *v.StateEntry) (n *v.TimerName, operation string, err error) {
	var t timed
	operation, ok := strings.CutPrefix(e.GetKey(), TimedPrefix(ref))
	if err := Decode(e, &t); err != nil {
		return nil, "", err
	}
	if !ok || !IsOperation(operation) {
		return nil, "", connect.NewError(connect.CodeDataLoss, fmt.Sprintf("invalid index entry %q of a scheduled command", e.GetKey()))
	}
	return NameMessage(t.Timer), operation, nil
}

// streams returns the ones whose erasure has to wait for the command.
func (t Timer) streams() []store.StreamRef {
	refs := slices.Concat(t.Schedule.Targets, t.Schedule.Tried)
	if t.Stream != (store.StreamRef{}) {
		refs = append(refs, t.Stream)
	}
	slices.SortFunc(refs, func(a, b store.StreamRef) int { return strings.Compare(TimedPrefix(a), TimedPrefix(b)) })
	return slices.Compact(refs)
}

// commandsOf collects the commands that wait or fire, by operation.
func commandsOf(all map[string]Timer) map[string]Timer {
	out := map[string]Timer{}
	for _, t := range all {
		if t.Schedule != nil {
			out[t.Schedule.Key] = t
		}
	}
	return out
}

// index returns what the changes of the timer do to the entries of its streams.
func (s timerState) index(changes []change) (map[store.StreamRef][]change, error) {
	now := map[string]Timer{s.name.key: s.name.value, s.firing.key: s.firing.value}
	before := commandsOf(now)
	for _, c := range changes {
		key := c.GetKey()
		if !strings.HasPrefix(key, timerNames) && !strings.HasPrefix(key, timerFirings) {
			continue
		}
		delete(now, key)
		if c.GetDelete() {
			continue
		}
		var t Timer
		if err := Decode(v.StateEntry_builder{Key: key, Value: c.GetValue()}.Build(), &t); err != nil {
			return nil, err
		}
		now[key] = t
	}
	after, out := commandsOf(now), map[store.StreamRef][]change{}
	for operation, t := range after {
		var kept []store.StreamRef
		if old, ok := before[operation]; ok {
			kept = old.streams() // The firing of a command keeps its streams.
		}
		for _, ref := range t.streams() {
			if slices.Contains(kept, ref) {
				continue
			}
			out[ref] = append(out[ref], Put(TimedPrefix(ref)+operation, timed{t.Schedule.Timer}, Any))
		}
	}
	for operation, t := range before {
		if _, ok := after[operation]; ok {
			continue
		}
		for _, ref := range t.streams() {
			out[ref] = append(out[ref], Delete(TimedPrefix(ref)+operation, Any))
		}
	}
	return out, nil
}

// Apply makes the change and passes on what to write, for each shard once.
func (tx TimerTx) Apply(r *v.ChangeTimerRequest, write func(*v.ApplyStateRequest) error) (*v.ChangeTimerResponse, error) {
	tx.loaded = new(timerState)
	out, changes, err := tx.Change(r)
	if err != nil || len(changes) == 0 {
		return out, err
	}
	return out, tx.write(changes, write)
}

func (tx TimerTx) write(changes []change, write func(*v.ApplyStateRequest) error) error {
	index, err := tx.loaded.index(changes)
	if err != nil {
		return err
	}
	shards := map[int][]change{tx.Shard: changes}
	for ref, entries := range index {
		j := store.Shard(ref, tx.Shards)
		shards[j] = append(shards[j], entries...)
	}
	for _, j := range slices.Sorted(maps.Keys(shards)) {
		if err := write(v.ApplyStateRequest_builder{Shard: int32(j), Changes: shards[j]}.Build()); err != nil {
			return err
		}
	}
	return nil
}

// admits tells whether a command can still run on the streams. It fails while
// one of them is closed. The reaction to an event of the closed stream itself
// goes on: the erasure waits for that event, and then finds the command.
func (tx TimerTx) admits(streams []store.StreamRef) (bool, error) {
	var closed error
	for _, ref := range streams {
		m, err := tx.Mark(ref)
		switch {
		case err != nil:
			return false, err
		case m == StreamErased:
			return false, nil
		case m == StreamClosed && (tx.Cause == nil || tx.Cause.Stream != ref):
			closed = cellatomic.Closing(ref)
		}
	}
	return closed == nil, closed
}

// runs is admits for a caller that needs the command.
func (tx TimerTx) runs(streams []store.StreamRef) error {
	ok, err := tx.admits(streams)
	if err == nil && !ok {
		return cellatomic.Deleted()
	}
	return err
}

// Forget ends a command of a stream that was erased before a restore. It had
// ended then, but the backup does not know how.
func (tx TimerTx) Forget(n *v.TimerName, operation string, write func(*v.ApplyStateRequest) error) error {
	tx.loaded = new(timerState)
	state, err := tx.load(n, operation)
	if err != nil {
		return err
	}
	// The ledger of the timers can say something else than the end that is
	// written here, so no review compares the two.
	state.booking.value.Ledger = ""
	switch {
	case state.firing.found():
		return tx.write(state.finish(v.TimerBooking_STATE_FIRED), write)
	case state.waits(operation):
		changes := []change{state.take()}
		if err := state.next(n); err != nil {
			return err
		}
		changes = append(changes, state.name.put())
		if state.booking.found() {
			state.booking.value.State, state.booking.value.Generation = v.TimerBooking_STATE_FIRED, state.name.value.Generation
			changes = append(changes, state.booking.put())
		}
		return tx.write(changes, write)
	}
	return connect.NewError(connect.CodeDataLoss, fmt.Sprintf("the scheduled command %q is not on its timer", operation))
}
