package cellstate

import (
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

// Parks holds parked streams of one subscriber on one shard. The events of a
// parked stream from Failure.Next through the shard's checkpoint are unread.
//
// Any number of streams can wait. So a Cell never reads them all for a delivery: it
// finds the ones to retry in an index (Slot), and looks up the streams of a page.
type Parks struct {
	streams map[store.StreamRef]Failure
	entries map[store.StreamRef]*v.StateEntry
}

// ReadParks decodes entries under ParkedRoot. One without a version is no stream.
func ReadParks(entries []*v.StateEntry) (Parks, error) {
	p := Parks{make(map[store.StreamRef]Failure, len(entries)), make(map[store.StreamRef]*v.StateEntry, len(entries))}
	for _, e := range entries {
		if e.GetVersion() == 0 {
			continue
		}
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

// Page keeps the first of these streams whose failures fit into one delivery and one
// transaction, and at least one. The text of a failure can be long.
func (p Parks) Page(streams []store.StreamRef) []store.StreamRef {
	size := 0
	for i, ref := range streams {
		if size += len(p.entries[ref].GetValue()); size > 1<<20 && i > 0 {
			return streams[:i]
		}
	}
	return streams
}

// Each visits the first unread version of every parked stream.
func (p Parks) Each(visit func(ref store.StreamRef, next uint64) error) error {
	for ref, f := range p.streams {
		if err := visit(ref, f.Next); err != nil {
			return err
		}
	}
	return nil
}

// needs names the event that a worker has to know to handle this one, if it waits
// for one. After a skip nothing does, and an operator decides about a reserved one.
func (f Failure) needs() string {
	if f.skips(f.Position) || f.Reserved() {
		return ""
	}
	return f.Needs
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
	Effects PendingEffects
	// Needs is Lane.Needs.
	Needs      map[string]int
	Name       string
	Generation uint64
	Now        time.Time
	Request    *v.AckRequest
	// Read returns an event of the acknowledged part of the grant, or nil for
	// a deleted one. Pending does so for the rest. Both fail for any other
	// position.
	Read, Pending func(position string) (*v.ClusterRecord, error)
	// Current holds the entries of Keys.
	Current map[string]*v.StateEntry
	// CatchUps are the streams of the grant, in the order of its events. A grant of the
	// shard itself has none. Moved then tells whether the checkpoint moves.
	CatchUps []CatchUp
	Moved    bool
}

// Keys names the entries to pass in Current: those of the retried streams, or the
// failure of the shard.
func (s Settlement) Keys() []string {
	if len(s.CatchUps) == 0 {
		return []string{Failing(s.Name)}
	}
	keys := make([]string, len(s.CatchUps))
	for i, c := range s.CatchUps {
		keys[i] = ParkedKey(s.Name, c.Stream)
	}
	return keys
}

// FailureKey names the entry that tells of the failure and the skips of an event in a
// grant.
func FailureKey(name string, catchUps []CatchUp, event *v.ClusterRecord) string {
	if len(catchUps) == 0 || event == nil {
		return Failing(name)
	}
	return ParkedKey(name, recordStream(event))
}

// Passed updates the failure of a shard whose checkpoint moves without a grant,
// because its next events are deleted or belong to parked streams. The entry of
// the failure is current. Read returns an event that the checkpoint passes and
// fails for any other, as for a Settlement.
func Passed(name string, now time.Time, current *v.StateEntry, read func(string) (*v.ClusterRecord, error)) ([]*v.StateChange, error) {
	return Settlement{Name: name, Now: now, Current: map[string]*v.StateEntry{Failing(name): current}, Moved: true, Read: read, Request: &v.AckRequest{}}.Changes()
}

// Changes returns the state to write in the transaction that ends the grant.
func (s Settlement) Changes() ([]*v.StateChange, error) {
	if err := s.checkEffects(); err != nil {
		return nil, err
	}
	if len(s.CatchUps) > 0 {
		return s.settleCatchUps()
	}
	var old Failure
	current := s.Current[Failing(s.Name)]
	if current.GetVersion() != 0 {
		if err := Decode(current, &old); err != nil {
			return nil, err
		}
	}
	if old.Reserved() {
		return nil, reserved()
	}
	parked, blocked := s.Request.GetPark(), s.Request.GetBlocked()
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
	if blocked == nil && (!s.Moved || current.GetVersion() == 0) {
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
			if f.RetryAt.IsZero() || f.Needs != "" {
				// The deletion of the stream does not end the wait of the shard, and the
				// shard does not wait for the parked streams.
				f.RetryAt = s.Now.Add(elsewherePause).Truncate(time.Microsecond)
			}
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
	case current.GetVersion() == 0 || next.Position == old.Position && len(ahead) == len(old.Skipped):
	case next.Position == "" && len(ahead) == 0:
		changes = append(changes, Delete(Failing(s.Name), Any))
	default:
		changes = append(changes, Put(Failing(s.Name), next, Any))
	}
	return changes, nil
}

func reserved() error {
	return connect.NewError(connect.CodeAborted, "the operator reserved this failure")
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
	if len(s.CatchUps) > 0 {
		return s.skipsCaughtUp()
	}
	var old Failure
	current := s.Current[Failing(s.Name)]
	if current.GetVersion() == 0 {
		return 0, nil
	}
	if err := Decode(current, &old); err != nil || len(old.ByOperator) == 0 {
		return 0, err
	}
	// The streams that are parked after it, by the version they go on with.
	held := map[store.StreamRef]uint64{}
	for _, p := range s.Request.GetPark() {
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
		if passed, err := s.passes(pos); err != nil {
			return 0, err
		} else if !passed {
			continue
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

// caughtUp is what an acknowledgement says about one stream of a grant that retries.
type caughtUp struct {
	CatchUp
	// parked is the event that fails again. The events before it are done.
	parked *v.ParkedEvent
	// through is the last event that is done. Zero is none, and the stream stays as it is.
	through uint64
}

// caughtUp divides the acknowledgement by the streams of the grant. The events are in
// the order of the streams, so those before the last completed one are done.
func (s Settlement) caughtUp() ([]caughtUp, error) {
	if s.Request.HasBlocked() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "a retry parks its own streams only")
	}
	out := make([]caughtUp, len(s.CatchUps))
	find := func(pos string) (int, uint64, error) {
		rec, err := s.Read(pos)
		if err != nil || rec == nil {
			return -1, 0, err // Its stream was deleted meanwhile.
		}
		i := slices.IndexFunc(s.CatchUps, func(c CatchUp) bool {
			return c.Stream == recordStream(rec) && c.From <= rec.GetVersion() && rec.GetVersion() <= c.Through
		})
		if i < 0 {
			return 0, 0, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		return i, rec.GetVersion(), nil
	}
	last, partly := len(out)-1, uint64(0)
	if pos := s.Request.GetThroughPosition(); pos != "" {
		var err error
		if last, partly, err = find(pos); err != nil {
			return nil, err
		}
		if last < 0 {
			// The streams before it are done all the same.
			last = slices.IndexFunc(s.CatchUps, func(c CatchUp) bool { return s.Current[ParkedKey(s.Name, c.Stream)].GetVersion() == 0 })
		}
	}
	for i, c := range s.CatchUps {
		out[i].CatchUp = c
		switch {
		case i < last || i == last && partly == 0:
			out[i].through = c.Through
		case i == last:
			out[i].through = partly
		}
	}
	for _, p := range s.Request.GetPark() {
		i, version, err := find(p.GetPosition())
		if err != nil {
			return nil, err
		}
		if i < 0 {
			continue
		}
		if out[i].parked != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, "a stream is parked twice")
		}
		out[i].parked, out[i].through = p, version-1
	}
	return out, nil
}

// retried reads what was stored of a stream of the grant. It is nil after the deletion of
// the stream.
func (s Settlement) retried(c caughtUp) (*Failure, error) {
	e := s.Current[ParkedKey(s.Name, c.Stream)]
	if e.GetVersion() == 0 {
		return nil, nil
	}
	old := new(Failure)
	return old, Decode(e, old)
}

func (s Settlement) settleCatchUps() ([]*v.StateChange, error) {
	streams, err := s.caughtUp()
	if err != nil {
		return nil, err
	}
	var changes []*v.StateChange
	for _, c := range streams {
		old, err := s.retried(c)
		if err != nil {
			return nil, err
		}
		key := ParkedKey(s.Name, c.Stream)
		switch {
		case old == nil:
		case old.Reserved():
			return nil, reserved()
		case c.parked != nil:
			f, err := s.failure(s.Read, *old, c.parked)
			if err != nil {
				return nil, err
			}
			if !old.skips(f.Position) { // Otherwise the operator skipped it during this grant.
				changes = append(changes, Put(key, f, Any))
			}
		case c.through == 0:
		case c.through < c.Through || c.More:
			changes = append(changes, Put(key, Failure{Stream: c.Stream, Next: c.through + 1, Generation: s.Generation, RetryAt: s.Now}, Any))
		default:
			changes = append(changes, Delete(key, Any))
		}
	}
	return changes, nil
}

func (s Settlement) skipsCaughtUp() (uint64, error) {
	streams, err := s.caughtUp()
	if err != nil {
		return 0, err
	}
	var n uint64
	for _, c := range streams {
		old, err := s.retried(c)
		if err != nil {
			return 0, err
		}
		if old == nil || old.skips(c.parked.GetPosition()) {
			continue // In the second case the entry stays, and all of its events come again.
		}
		for _, pos := range old.ByOperator {
			rec, err := s.Read(pos)
			if err != nil {
				return 0, err
			}
			if rec != nil && rec.GetVersion() <= c.through {
				n++
			}
		}
	}
	return n, nil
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
		// nobody tells about the View. A worker that knows the event asks for it.
		f.Waits, f.Needs = 1, p.GetNeeds()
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
		switch {
		case f.Needs == "":
			f.RetryAt = s.Now.Add(waitBackoff(f.Waits)).Truncate(time.Microsecond)
		case p.GetElsewhere():
			f.RetryAt = s.Now.Add(elsewhereBackoff(s.Needs[f.Needs])).Truncate(time.Microsecond)
		}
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

// Room is how many more streams a grant of the shard may park after a failure.
// counted is Lane.Counted.
func Room(maxParked uint32, counted int) uint32 {
	return uint32(max(0, int64(maxParked)-int64(counted)))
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
