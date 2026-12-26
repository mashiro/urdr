package cellstate

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// ParkedRoot groups a subscriber's parked streams on one shard.
func ParkedRoot(name string) string { return Failing(name) + "/" }

// ParkedKey names the entry that marks one stream as parked.
func ParkedKey(name string, ref store.StreamRef) string {
	return ParkedRoot(name) + Component(ref.Type) + "/" + Component(ref.ID)
}

// Parks holds one subscriber's parked streams on one shard. The events of a
// parked stream from Failure.Next through the shard's checkpoint are unread.
type Parks struct {
	streams map[store.StreamRef]Failure
	entries map[store.StreamRef]*v.StateEntry
}

// ReadParks decodes every entry under ParkedRoot.
func ReadParks(entries []*v.StateEntry) (Parks, error) {
	p := Parks{make(map[store.StreamRef]Failure, len(entries)), make(map[store.StreamRef]*v.StateEntry, len(entries))}
	for _, e := range entries {
		var f Failure
		if err := Decode(e, &f); err != nil {
			return Parks{}, err
		}
		if f.Stream == (store.StreamRef{}) || f.Next == 0 {
			return Parks{}, connect.NewError(connect.CodeDataLoss, "invalid parked stream")
		}
		p.streams[f.Stream], p.entries[f.Stream] = f, e
	}
	return p, nil
}

// Len counts the parked streams.
func (p Parks) Len() int { return len(p.streams) }

// Holds reports whether the shard's own grants leave this record out.
func (p Parks) Holds(rec *v.ClusterRecord) bool {
	_, ok := p.streams[recordStream(rec)]
	return ok
}

// Unread reports whether an event at or before the checkpoint is held.
func (p Parks) Unread(rec *v.ClusterRecord) bool {
	f, ok := p.streams[recordStream(rec)]
	return ok && rec.GetVersion() >= f.Next
}

// Next returns the first unread version of a parked stream.
func (p Parks) Next(ref store.StreamRef) uint64 { return p.streams[ref].Next }

// Entry returns the entry of a parked stream for the delivery.
func (p Parks) Entry(ref store.StreamRef) *v.StateEntry { return p.entries[ref] }

// Each visits the first unread version of every parked stream.
func (p Parks) Each(visit func(ref store.StreamRef, next uint64) error) error {
	for ref, f := range p.streams {
		if err := visit(ref, f.Next); err != nil {
			return err
		}
	}
	return nil
}

// due returns when the stream may be retried, or false for never. A pause or
// another handler version starts a generation, which retries every stream.
func (f Failure) due(generation uint64) (time.Time, bool) {
	if f.Reserved() {
		return time.Time{}, false
	}
	if f.Generation != generation {
		return time.Time{}, true
	}
	return f.RetryAt, !f.Stopped
}

// laterGrace is how long an event that waits for a later release is kept for the
// workers that are not behind once it is due. Then all get it again, because the
// reason can have gone: the stream was deleted, or the unknown event does not matter
// any more. A worker of a later release asks much sooner.
const laterGrace = 30 * time.Second

// LaterGrace is laterGrace for a worker that is behind, and zero for any other.
func LaterGrace(behind bool) time.Duration {
	if behind {
		return laterGrace
	}
	return 0
}

// waitsForLater reports whether the event waits for a process of a later release.
// After a skip nothing waits for one.
func (f Failure) waitsForLater() bool { return f.Later && !f.skips(f.Position) }

// later is waitsForLater in a generation. A new one offers every event to all once.
func (f Failure) later(generation uint64) bool {
	return f.waitsForLater() && f.Generation == generation
}

// Due returns the stream that a worker retries now, the longest due first. The
// order of the streams decides between equal times, so that every Cell takes the
// same one.
func (p Parks) Due(generation uint64, now time.Time, behind bool) (store.StreamRef, bool) {
	var first store.StreamRef
	var at time.Time
	found := false
	for ref, f := range p.streams {
		t, ok := f.due(generation)
		if f.later(generation) {
			t = t.Add(LaterGrace(behind))
		}
		if ok && !now.Before(t) && (!found || cmp.Or(t.Compare(at), cmp.Compare(ref.Type, first.Type), cmp.Compare(ref.ID, first.ID)) < 0) {
			first, at, found = ref, t, true
		}
	}
	return first, found
}

// NextRetry returns the time before which no stream is due, or zero when none
// will be. later is that of the streams which wait for a later release, and at that
// of the others. A lane keeps them so that an idle worker reads no parked stream.
func (p Parks) NextRetry(generation uint64, now time.Time) (at, later time.Time) {
	for _, f := range p.streams {
		if t, ok := f.due(generation); ok {
			if t.IsZero() {
				t = now
			}
			if f.later(generation) {
				later = Earlier(later, t)
			} else {
				at = Earlier(at, t)
			}
		}
	}
	return at, later
}

// Copy gives another subscriber the unread events of these streams and the skips
// of the shard, whose own failure entry can be nil. The time is by the clock
// that decides when a stream is due. It also records where each stream begins
// for that subscriber.
func (p Parks) Copy(name string, shard *v.StateEntry, now time.Time) ([]*v.StateChange, error) {
	var changes []*v.StateChange
	for ref, f := range p.streams {
		changes = append(changes,
			Put(ParkedKey(name, ref), Failure{Stream: ref, Next: f.Next, RetryAt: now, Skipped: f.Skipped}, Any),
			Put(InheritedKey(name, ref), Inherited{First: f.Next}, Any))
	}
	if shard.GetVersion() != 0 {
		var f Failure
		if err := Decode(shard, &f); err != nil {
			return nil, err
		}
		if len(f.Skipped) > 0 {
			changes = append(changes, Put(Failing(name), Failure{Skipped: f.Skipped}, Any))
		}
	}
	return changes, nil
}

// Earlier returns the earlier of two times, where zero means never.
func Earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// CatchUp identifies the events of a grant that catches a parked stream up with
// the shard. The checkpoint stays while such a grant is out.
type CatchUp struct {
	Stream        store.StreamRef
	From, Through uint64
	// More reports held events after Through.
	More bool `json:",omitempty"`
}

// Settlement is what a Cell knows when it accepts an acknowledgement. The
// caller holds the lane, so no other grant or skip can interleave.
type Settlement struct {
	Effects    PendingEffects
	Name       string
	Generation uint64
	Now        time.Time
	Request    *v.AckRequest
	// Read returns an event of the acknowledged part of the grant, or nil for
	// a deleted one. Pending does so for the rest. Both fail for any other
	// position.
	Read, Pending func(position string) (*v.ClusterRecord, error)
	// Current is the entry of the retried stream, or the shard's failure.
	Current *v.StateEntry
	// CatchUp is nil for a grant of the shard itself. Moved then tells
	// whether the checkpoint moves.
	CatchUp *CatchUp
	Moved   bool
}

// Key names the entry to pass as Current.
func (s Settlement) Key() string {
	if s.CatchUp != nil {
		return ParkedKey(s.Name, s.CatchUp.Stream)
	}
	return Failing(s.Name)
}

// Passed updates the failure of a shard whose checkpoint moves without a grant,
// because its next events are deleted or belong to parked streams. The entry of
// the failure is current. Read returns an event that the checkpoint passes and
// fails for any other, as for a Settlement.
func Passed(name string, now time.Time, current *v.StateEntry, read func(string) (*v.ClusterRecord, error)) ([]*v.StateChange, error) {
	return Settlement{Name: name, Now: now, Current: current, Moved: true, Read: read, Request: &v.AckRequest{}}.Changes()
}

// Changes returns the state to write in the transaction that ends the grant.
func (s Settlement) Changes() ([]*v.StateChange, error) {
	if err := s.checkEffects(); err != nil {
		return nil, err
	}
	var old Failure
	if s.Current.GetVersion() != 0 {
		if err := Decode(s.Current, &old); err != nil {
			return nil, err
		}
	}
	if old.Reserved() {
		return nil, connect.NewError(connect.CodeAborted, "the operator reserved this failure")
	}
	parked, blocked := s.Request.GetPark(), s.Request.GetBlocked()
	if s.CatchUp != nil {
		if s.Current.GetVersion() == 0 {
			return nil, nil // Its stream was deleted meanwhile.
		}
		if blocked != nil || len(parked) > 1 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "a retry parks its own stream only")
		}
		return s.settleCatchUp(old, parked)
	}
	var changes []*v.StateChange
	for _, p := range parked {
		f, err := s.failure(s.Read, old, p)
		if err != nil {
			return nil, err
		}
		if f.Stream != (store.StreamRef{}) {
			if old.skips(f.Position) { // The operator skipped it during this grant.
				f.Skipped, f.Stopped, f.RetryAt = []string{f.Position}, false, s.Now
				f.ByOperator = old.byOperator(f.Skipped)
			}
			changes = append(changes, Put(ParkedKey(s.Name, f.Stream), f, Any))
		}
	}
	if blocked == nil && (!s.Moved || s.Current.GetVersion() == 0) {
		return changes, nil
	}
	var ahead []string
	for _, pos := range old.Skipped {
		passed, err := s.passes(pos)
		if err != nil {
			return nil, err
		}
		if !passed {
			ahead = append(ahead, pos)
		}
	}
	if blocked != nil {
		f, err := s.failure(s.Pending, old, blocked)
		if err != nil {
			return nil, err
		}
		// The operator can have skipped the event during this grant.
		if f.Position != "" && !old.skips(f.Position) {
			f.Skipped, f.ByOperator, f.Stopped = ahead, old.byOperator(ahead), false
			return append(changes, Put(Failing(s.Name), f, Any)), nil
		}
	}
	// The failed event can still be ahead, not tried by this grant.
	next := old
	if passed, err := s.passes(old.Position); err != nil {
		return nil, err
	} else if passed || old.Position == "" {
		next = Failure{RetryAt: s.Now}
	}
	next.Skipped, next.ByOperator = ahead, old.byOperator(ahead)
	switch {
	case s.Current.GetVersion() == 0 || next.Position == old.Position && len(ahead) == len(old.Skipped):
	case next.Position == "" && len(ahead) == 0:
		changes = append(changes, Delete(Failing(s.Name), Any))
	default:
		changes = append(changes, Put(Failing(s.Name), next, Any))
	}
	return changes, nil
}

// byOperator returns the ones that an operator skipped.
func (f Failure) byOperator(positions []string) []string {
	var out []string
	for _, pos := range positions {
		if slices.Contains(f.ByOperator, pos) {
			out = append(out, pos)
		}
	}
	return out
}

// OperatorSkips counts the events that an operator skipped and that this
// acknowledgement resolves. It leaves out a deleted one, and one that a parked
// stream still holds. Add them to the lane in the transaction that ends the
// grant.
func (s Settlement) OperatorSkips() (uint64, error) {
	var old Failure
	if s.Current.GetVersion() == 0 {
		return 0, nil
	}
	if err := Decode(s.Current, &old); err != nil || len(old.ByOperator) == 0 {
		return 0, err
	}
	// The streams that are parked after it, by the version they go on with.
	held := map[store.StreamRef]uint64{}
	if s.CatchUp != nil {
		held[s.CatchUp.Stream] = s.CatchUp.Through + 1
		if pos := s.Request.GetThroughPosition(); pos != "" {
			rec, err := s.Read(pos)
			if err != nil || rec == nil {
				return 0, err
			}
			held[s.CatchUp.Stream] = rec.GetVersion() + 1
		}
	}
	for _, p := range s.Request.GetPark() {
		if s.CatchUp != nil && old.skips(p.GetPosition()) {
			return 0, nil // The entry stays, and all of its events come again.
		}
		rec, err := s.Read(p.GetPosition())
		if err != nil {
			return 0, err
		}
		if rec != nil {
			held[recordStream(rec)] = rec.GetVersion()
		}
	}
	var n uint64
	for _, pos := range old.ByOperator {
		if s.CatchUp == nil {
			if passed, err := s.passes(pos); err != nil {
				return 0, err
			} else if !passed {
				continue
			}
		}
		rec, err := s.Read(pos)
		if err != nil {
			return 0, err
		}
		if rec == nil {
			continue
		}
		if next, ok := held[recordStream(rec)]; !ok || rec.GetVersion() < next {
			n++
		}
	}
	return n, nil
}

// passes reports whether the checkpoint moves past the event at pos.
func (s Settlement) passes(pos string) (bool, error) {
	if !s.Moved || pos == "" {
		return false, nil
	}
	_, err := s.Read(pos)
	if connect.CodeOf(err) == connect.CodeInvalidArgument {
		return false, nil
	}
	return err == nil, err
}

func (s Settlement) settleCatchUp(old Failure, parked []*v.ParkedEvent) ([]*v.StateChange, error) {
	key := ParkedKey(s.Name, s.CatchUp.Stream)
	if len(parked) == 1 {
		f, err := s.failure(s.Read, old, parked[0])
		if err != nil {
			return nil, err
		}
		if f.Stream == (store.StreamRef{}) {
			return []*v.StateChange{Delete(key, Any)}, nil
		}
		if f.Stream != s.CatchUp.Stream || f.Next < s.CatchUp.From || f.Next > s.CatchUp.Through {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		if old.skips(f.Position) {
			return nil, nil // The operator skipped it during this grant.
		}
		return []*v.StateChange{Put(key, f, Any)}, nil
	}
	through, more := s.CatchUp.Through, s.CatchUp.More
	if pos := s.Request.GetThroughPosition(); pos != "" {
		rec, err := s.Read(pos)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			return []*v.StateChange{Delete(key, Any)}, nil
		}
		if recordStream(rec) != s.CatchUp.Stream || rec.GetVersion() < s.CatchUp.From || rec.GetVersion() > through {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		more = more || rec.GetVersion() < through
		through = rec.GetVersion()
	}
	if !more {
		return []*v.StateChange{Delete(key, Any)}, nil
	}
	return []*v.StateChange{Put(key, Failure{Stream: s.CatchUp.Stream, Next: through + 1, Generation: s.Generation, RetryAt: s.Now}, Any)}, nil
}

// failure continues old when the same event fails again. It is empty when the
// event was deleted meanwhile.
func (s Settlement) failure(read func(string) (*v.ClusterRecord, error), old Failure, p *v.ParkedEvent) (Failure, error) {
	rec, err := read(p.GetPosition())
	if err != nil || rec == nil {
		return Failure{}, err
	}
	f := Failure{
		Generation: s.Generation, Position: p.GetPosition(), Error: p.GetError(),
		Since: s.Now, UpdatedAt: s.Now,
		Stream: recordStream(rec), Next: rec.GetVersion(), Case: rec.GetEvent().GetEventCase(),
	}
	same := old.Position == f.Position && old.Generation == f.Generation
	if p.GetWaiting() {
		// This is no failure. The checks go on at a bounded interval, also when
		// nobody tells about the View or the other process.
		f.Waits, f.Later = 1, p.GetLaterRelease()
		if same {
			// The handler can have failed on what it does now, and does so again when it
			// goes on.
			f.Failures, f.Unread, f.Counted, f.FailedSince = old.Failures, old.Unread, old.Counted, old.Since
			if old.Waits > 0 {
				f.Since, f.Waits, f.FailedSince = old.Since, old.Waits+1, old.FailedSince
			}
			if f.Failures == 0 {
				f.FailedSince = time.Time{}
			}
		}
		f.RetryAt = s.Now.Add(waitBackoff(f.Waits)).Truncate(time.Microsecond)
		return f, nil
	}
	f.Failures = 1
	if same && old.Failures > 0 {
		f.Since, f.Failures, f.Unread, f.Counted = old.Since, old.Failures+1, old.Unread, old.Counted
		if old.Waits > 0 {
			// The time that it waited does not count for giving up.
			f.Since = old.FailedSince
			if f.Counted.IsZero() && f.Unread == 0 {
				f.Counted = f.Since
			}
			if !f.Counted.IsZero() {
				f.Counted = f.Counted.Add(s.Now.Sub(old.Since))
			}
		}
	}
	if p.GetUnreadStep() {
		f.Unread, f.Counted = f.Failures, time.Time{}
	} else if f.Unread > 0 && f.Counted.IsZero() {
		f.Counted = s.Now
	}
	// PostgreSQL keeps the time of the lane in microseconds.
	f.RetryAt = s.Now.Add(Backoff(f.Failures, time.Duration(s.Request.GetMaxBackoffMillis())*time.Millisecond)).Truncate(time.Microsecond)
	f.Stopped = s.Request.HasMaxRetries() && f.Failures-f.Unread > int(s.Request.GetMaxRetries())
	return f, nil
}

func recordStream(rec *v.ClusterRecord) store.StreamRef {
	return store.StreamRef{Type: rec.GetStreamType(), ID: rec.GetStreamId()}
}

// Room is how many more streams a grant of the shard may park.
func Room(maxParked uint32, parked int) uint32 {
	return uint32(max(0, int64(maxParked)-int64(parked)))
}

// ListParked implements the call of a Cell that keeps its failures here. Its
// pages are in shard and key order.
func ListParked(ctx context.Context, c Storage, r *v.ListParkedRequest) (*v.ListParkedResponse, error) {
	page := newPage(r.GetLimit())
	root := ParkedRoot(r.GetSubscriber())
	first, key := 0, ""
	if after := r.GetAfter(); after != "" {
		shard, stream, ok := strings.Cut(after, "/")
		n, err := strconv.Atoi(shard)
		if !ok || err != nil || n < 0 || n >= c.Shards() {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid parked stream cursor")
		}
		first, key = n, root+stream
	}
	var marker Marker
	generation, err := Get(ctx, c, 0, GenerationKey(r.GetSubscriber()), &marker)
	if err != nil {
		return nil, err
	}
	if marker.Paused {
		generation = 0 // Nothing is retried before a resume.
	}
	var out []*v.DeliveryFailure
	last := ""
	for j := first; j < c.Shards(); j++ {
		for {
			count := page.scan()
			entries, err := Scan(ctx, c, j, root, key, count)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				if !page.add(e) {
					return v.ListParkedResponse_builder{Streams: out, Next: last}.Build(), nil
				}
				var f Failure
				if err := Decode(e, &f); err != nil {
					return nil, err
				}
				key = e.GetKey()
				out, last = append(out, f.message(uint64(generation))), strconv.Itoa(j)+"/"+key[len(root):]
			}
			if len(entries) < count {
				break
			}
		}
		key = ""
	}
	return v.ListParkedResponse_builder{Streams: out}.Build(), nil
}
