package foundationdb

import (
	"encoding/binary"
	"sync"

	"bytes"
	"context"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// slotKey is the place of a parked stream in the index. The keys of a lane have the order
// of cellstate.Slot.
func (g *gateway) slotKey(j int, name string, s cellstate.Slot) fdb.Key {
	return g.key(j, "parked", name, s.Group, int64(s.Generation), s.At.UnixMicro(), s.Stream.Type, s.Stream.ID)
}

// waits reads the first n slots in the range of the prefix, which names a lane or one
// group of it. Zero is all.
func (g *gateway) waits(tx fdb.ReadTransaction, prefix fdb.Key, n int) ([]cellstate.Slot, error) {
	rows := tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Limit: n, Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
	slots := make([]cellstate.Slot, len(rows))
	for i, row := range rows {
		parts, err := tuple.Unpack(row.Key)
		if err != nil || len(parts) < 6 {
			return nil, gap()
		}
		parts = parts[len(parts)-5:]
		group, a := parts[0].(string)
		generation, b := parts[1].(int64)
		at, c := parts[2].(int64)
		typ, d := parts[3].(string)
		id, e := parts[4].(string)
		if !a || !b || !c || !d || !e {
			return nil, gap()
		}
		slots[i] = cellstate.Slot{Group: group, Generation: uint64(generation), At: time.UnixMicro(at).UTC(), Stream: store.StreamRef{Type: typ, ID: id}}
	}
	return slots, nil
}

// retryAt is cellstate.RetryAt for the index as the transaction has it now.
func (g *gateway) retryAt(tx fdb.Transaction, j int, name string, generation uint64) (time.Time, error) {
	slots, err := g.waits(tx.Snapshot(), g.key(j, "parked", name, ""), 1)
	if err != nil || len(slots) == 0 {
		return time.Time{}, err
	}
	return cellstate.RetryAt(&slots[0], generation, g.clockNow().UTC()), nil
}

// parkedStreams returns the first streams of the index, those that anybody retries before
// the others.
func (g *gateway) parkedStreams(tx fdb.ReadTransaction, j int, name string, n int) ([]store.StreamRef, error) {
	slots, err := g.waits(tx, g.key(j, "parked", name), n)
	return cellstate.Index(slots).Streams(n), err
}

// parks looks up which of the streams are parked. Every change to them also writes the
// lane, so its conflict read covers them. Only the deletion of a stream removes one alone.
func (g *gateway) parks(tx fdb.ReadTransaction, j int, name string, streams []store.StreamRef) (cellstate.Parks, error) {
	keys := make([]string, len(streams))
	for i, ref := range streams {
		keys[i] = cellstate.ParkedKey(name, ref)
	}
	entries, err := g.readState(tx, j, keys)
	if err != nil {
		return cellstate.Parks{}, err
	}
	return cellstate.ReadParks(entries)
}

// unparkedKey counts the parked streams that deletions have removed, by the event that
// they waited for. A deletion must not wait for the lane, which workers write every few
// milliseconds. The next pull that reads a parked stream takes them off it (recount).
func (g *gateway) unparkedKey(j int, name, needs string) fdb.Key {
	return g.key(j, "unparked", name, needs)
}

// unparked returns the lane without the parked streams that deletions have removed, and
// the keys that count them.
func (g *gateway) unparked(tx fdb.ReadTransaction, j int, name string, l cellstate.Lane, now time.Time) (cellstate.Lane, []fdb.Key, error) {
	if l.Parked == 0 {
		return l, nil, nil
	}
	prefix := g.key(j, "unparked", name)
	var counted []fdb.Key
	gone := cellstate.DeliveryChange{Needs: map[string]int{}}
	for _, row := range tx.GetRange(tupleChildren(prefix), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic() {
		parts, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(parts) != 1 || len(row.Value) != 8 {
			return l, nil, gap()
		}
		needs, ok := parts[0].(string)
		n := binary.LittleEndian.Uint64(row.Value)
		if !ok || n > uint64(l.Parked) {
			return l, nil, gap()
		}
		counted = append(counted, row.Key)
		gone.Parked -= int(n)
		if needs != "" {
			gone.Needs[needs] = -int(n)
		}
	}
	if len(counted) > 0 {
		l = gone.Apply(l, now)
	}
	if l.Parked == 0 {
		l.RetryAt = time.Time{}
	}
	return l, counted, nil
}

// recount takes the deletions into the lane, which the caller has conflict-read and
// writes.
func (g *gateway) recount(tx fdb.Transaction, j int, name string, l *lane) error {
	next, counted, err := g.unparked(tx.Snapshot(), j, name, l.Lane, g.clockNow())
	if err != nil {
		return err
	}
	for _, key := range counted {
		// Another deletion since then must not be lost.
		if err := tx.AddReadConflictKey(key); err != nil {
			return err
		}
		tx.Clear(key)
	}
	l.Lane = next
	return nil
}

// anyParked looks for one entry. The lane counts at least the streams that are
// parked, so only a lane that counts some has to be looked at. With relyOn it
// needs no other conflict: only a parked stream adds an entry, which calls
// setBack.
func (g *gateway) anyParked(tx fdb.ReadTransaction, j int, name string) bool {
	return len(tx.GetRange(statePrefix(g.key(j, "state", cellstate.ParkedRoot(name))), fdb.RangeOptions{Limit: 1}).GetSliceOrPanic()) > 0
}

// heldPage reads up to limit events of a parked stream from version from
// through the shard checkpoint. It reports whether more are held.
func (g *gateway) heldPage(tx fdb.ReadTransaction, j int, l lane, ref store.StreamRef, from uint64, limit int) ([]*v.ClusterRecord, bool, error) {
	stamps, more, err := g.heldStamps(tx, j, l, ref, from, limit)
	if err != nil {
		return nil, false, err
	}
	records, err := g.heldBodies(tx, j, ref, from, stamps)
	return records, more || len(records) < len(stamps), err
}

// heldStamps finds these events.
func (g *gateway) heldStamps(tx fdb.ReadTransaction, j int, l lane, ref store.StreamRef, from uint64, limit int) ([]tuple.Versionstamp, bool, error) {
	raw := tx.Get(g.streamKey("head", ref)).MustGet()
	head, err := g.headNumber(raw)
	if err != nil || head < from {
		return nil, false, gap()
	}
	at, err := g.stamp(j, l.Position)
	if err != nil {
		return nil, false, gap()
	}
	// One more position than the page tells whether later ones are held.
	stamps, err := g.positions(tx, ref, from-1, int(min(uint64(limit)+1, head-from+1)), raw)
	if err != nil {
		return nil, false, err
	}
	if i := slices.IndexFunc(stamps, func(s tuple.Versionstamp) bool { return bytes.Compare(s.Bytes(), at.Bytes()) > 0 }); i >= 0 {
		stamps = stamps[:i]
	}
	if len(stamps) == 0 {
		return nil, false, gap()
	}
	return stamps[:min(len(stamps), limit)], len(stamps) > limit, nil
}

// heldBodies reads the events at these stamps, the first of which has version from. It
// stops early when they are large.
func (g *gateway) heldBodies(tx fdb.ReadTransaction, j int, ref store.StreamRef, from uint64, stamps []tuple.Versionstamp) ([]*v.ClusterRecord, error) {
	bodies := make([]fdb.FutureByteSlice, len(stamps))
	for i, s := range stamps {
		bodies[i] = tx.Get(g.key(j, "log", s))
	}
	records := make([]*v.ClusterRecord, 0, len(stamps))
	size := 0
	for i, f := range bodies {
		data := f.MustGet()
		size += len(data)
		if len(records) >= pageSize && size > pageSize*maxValue {
			break
		}
		rec := new(v.ClusterRecord)
		epoch, ok := decodeEvent(data, rec)
		if !ok || streamRef(rec) != ref || rec.GetVersion() != from+uint64(i) {
			return nil, gap()
		}
		if err := g.checkEpoch(j, stamps[i].Bytes(), epoch); err != nil {
			return nil, err
		}
		rec.SetPosition(g.position(j, stamps[i].Bytes()))
		records = append(records, rec)
	}
	return records, nil
}

// together runs f for each of n reads that need several round trips, some at a time. It
// passes a panic of f on, because Transact recovers those of failed reads.
func together(n int, f func(i int) error) error {
	errs, panics := make([]error, n), make([]any, n)
	slots := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i := range n {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() {
				panics[i] = recover()
				<-slots
			}()
			errs[i] = f(i)
		})
	}
	wg.Wait()
	for i := range n {
		if panics[i] != nil {
			panic(panics[i])
		}
		if errs[i] != nil {
			return errs[i]
		}
	}
	return nil
}

// reserveParked grants the held events of the streams that are due. It grants nothing
// when none is due after all.
func (g *gateway) reserveParked(tx fdb.Transaction, name string, j int, l *lane, knows []string) (*v.PullDeliveryResponse, error) {
	streams, err := cellstate.Retry(l.Known(knows), l.Epoch, g.clockNow(), func(group string, n int) ([]cellstate.Slot, error) {
		return g.waits(tx.Snapshot(), g.key(j, "parked", name, group), n)
	})
	if err != nil {
		return nil, err
	}
	if len(streams) == 0 {
		l.RetryAt, err = g.retryAt(tx, j, name, l.Epoch)
		return nil, err
	}
	parks, err := g.parks(tx.Snapshot(), j, name, streams)
	if err != nil {
		return nil, err
	}
	streams = parks.Page(streams)
	stamps, more := make([][]tuple.Versionstamp, len(streams)), make([]bool, len(streams))
	if err := together(len(streams), func(i int) (err error) {
		from := parks.Next(streams[i])
		if from == 0 {
			return gap()
		}
		stamps[i], more[i], err = g.heldStamps(tx.Snapshot(), j, *l, streams[i], from, widePageSize)
		return err
	}); err != nil {
		return nil, err
	}
	left := widePageSize
	for i := range streams {
		if len(stamps[i]) > left {
			stamps[i], more[i] = stamps[i][:left], true
		}
		if left -= len(stamps[i]); left == 0 {
			streams = streams[:i+1]
			break
		}
	}
	pages := make([][]*v.ClusterRecord, len(streams))
	if err := together(len(streams), func(i int) (err error) {
		pages[i], err = g.heldBodies(tx.Snapshot(), j, streams[i], parks.Next(streams[i]), stamps[i])
		return err
	}); err != nil {
		return nil, err
	}
	var records []*v.ClusterRecord
	var catchUps []cellstate.CatchUp
	var entries []*v.StateEntry
	size := 0
	for i, ref := range streams {
		page := pages[i]
		for n, rec := range page {
			if size += proto.Size(rec); len(records)+n >= pageSize && size > pageSize*maxValue {
				page, more[i] = page[:n], true
				break
			}
		}
		if len(page) == 0 {
			break // Another grant takes it.
		}
		// The deletion of the stream does not write the lane.
		if err := tx.AddReadConflictKey(g.key(j, "state", cellstate.ParkedKey(name, ref))); err != nil {
			return nil, err
		}
		from := parks.Next(ref)
		catchUps = append(catchUps, cellstate.CatchUp{Stream: ref, From: from, Through: from + uint64(len(page)) - 1, More: more[i] || len(page) < len(stamps[i])})
		records, entries = append(records, page...), append(entries, parks.Entry(ref))
		if len(page) < len(stamps[i]) {
			break
		}
	}
	l.ShardTurn = true
	p := g.issue(tx, name, j, l, grantToken{
		Start: l.Position, Stop: l.Position, After: l.Checkpoint, End: l.Checkpoint, Retry: true,
	}, records, catchUps...)
	out, err := cellstate.Delivery(p, l.Epoch, entries, l.Effects)
	if err == nil {
		out.SetParkRoom(uint32(len(catchUps))) // Their own.
	}
	return out, err
}

// settle records what an acknowledgement says about failed events. The caller
// has conflict-read the lane, ended its grant and written it. That l has the
// new checkpoint.
func (g *gateway) settle(tx fdb.Transaction, ticket grantToken, catchUps []cellstate.CatchUp, l lane, r *v.AckRequest) error {
	j := ticket.Shard
	if len(r.GetPark()) > widePageSize {
		return invalid()
	}
	positions := []string{r.GetBlocked().GetPosition(), r.GetThroughPosition()}
	for _, p := range r.GetPark() {
		positions = append(positions, p.GetPosition())
	}
	bodies := map[string]fdb.FutureByteSlice{}
	for _, pos := range positions {
		if s, err := g.stamp(j, pos); err == nil {
			bodies[pos] = tx.Snapshot().Get(g.key(j, "log", s))
		}
	}
	s := cellstate.Settlement{
		Effects: l.Effects, Needs: l.Needs, Name: ticket.Subscriber, Generation: l.Epoch, Now: g.clockNow().UTC(), Request: r,
		CatchUps: catchUps, Moved: l.Checkpoint > ticket.After,
		Read: g.grantReader(tx, j, bodies, ticket.Start, l.Position), Pending: g.grantReader(tx, j, bodies, l.Position, ticket.Stop),
	}
	if len(catchUps) > 0 {
		s.Read = g.grantReader(tx, j, bodies, "", l.Position)
	}
	current, err := g.readState(tx, j, s.Keys())
	if err != nil {
		return err
	}
	s.Current = map[string]*v.StateEntry{}
	for _, e := range current {
		s.Current[e.GetKey()] = e
	}
	changes, err := s.Changes()
	if err != nil || len(changes) == 0 {
		return err
	}
	skips, err := s.OperatorSkips()
	if err != nil {
		return err
	}
	if skips > 0 {
		l.OperatorSkips += skips
		tx.Set(g.key(j, "lane", ticket.Subscriber), encodeLane(l))
	}
	_, err = g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	return err
}

// passFailure updates the failure of a shard whose lane moved to l.Position
// without a grant. The caller writes the lane.
func (g *gateway) passFailure(tx fdb.Transaction, name string, j int, l *lane) error {
	end, err := g.stamp(j, l.Position)
	if err != nil {
		return gap()
	}
	entries, err := g.readState(tx, j, []string{cellstate.Failing(name)})
	if err != nil {
		return err
	}
	changes, err := cellstate.Passed(name, g.clockNow().UTC(), entries[0], func(pos string) (*v.ClusterRecord, error) {
		if s, err := g.stamp(j, pos); err != nil || bytes.Compare(s.Bytes(), end.Bytes()) > 0 {
			return nil, invalid()
		}
		return nil, nil
	})
	if err != nil || len(changes) == 0 {
		return err
	}
	if _, err := g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build()); err != nil {
		return err
	}
	written, err := readLane(tx.Get(g.key(j, "lane", name)).MustGet())
	if err != nil {
		return err
	}
	l.Failed, l.BlockedUntil, l.BlockedNeeds = written.Failed, written.BlockedUntil, written.BlockedNeeds
	return nil
}

// held counts the unread events of parked streams, and shows the first of each.
// The versions of a stream count its events, so a long backlog
// costs a few reads.
func (g *gateway) held(tx fdb.ReadTransaction, j int, streams []store.StreamRef, parks cellstate.Parks, l lane, show func(string, time.Time)) (n uint64, err error) {
	held, first := make([]uint64, len(streams)), make([]*v.ClusterRecord, len(streams))
	err = together(len(streams), func(i int) error {
		ref, next := streams[i], parks.Next(streams[i])
		if next == 0 {
			return gap()
		}
		last, err := g.lastHeld(tx, j, l, ref, next)
		if err != nil {
			return err
		}
		page, _, err := g.heldPage(tx, j, l, ref, next, 1)
		if err != nil {
			return err
		}
		held[i], first[i] = last-next+1, page[0]
		return nil
	})
	if err != nil {
		return 0, err
	}
	for i := range streams {
		show(first[i].GetPosition(), time.UnixMicro(first[i].GetRecordedMicros()))
		n += held[i]
	}
	return n, nil
}

// standing reads the parked streams of a lane, up to cellstate.MaxStanding, and counts
// the unread events of all.
func (g *gateway) standing(tx fdb.ReadTransaction, j int, name string, l *lane, show func(string, time.Time)) (cellstate.Parks, uint64, error) {
	var none cellstate.Parks
	var err error
	if l.Lane, _, err = g.unparked(tx, j, name, l.Lane, g.clockNow()); err != nil || l.Parked == 0 {
		return none, 0, err
	}
	streams, err := g.parkedStreams(tx, j, name, cellstate.MaxStanding(g.shards))
	if err != nil {
		return none, 0, err
	}
	parks, err := g.parks(tx, j, name, streams)
	if err != nil {
		return none, 0, err
	}
	n, err := g.held(tx, j, streams, parks, *l, show)
	return parks, n, err
}

// firstUnread finds the first event after the checkpoint that is not deleted. It
// gives up after some pages of deleted ones, which the next pull passes.
func (g *gateway) firstUnread(tx fdb.ReadTransaction, j int, l lane, tail uint64) (*v.ClusterRecord, error) {
	at, unread := l.Position, tail-l.Checkpoint
	for _, n := range []uint64{1, 16, widePageSize, widePageSize} {
		if n = min(n, unread); n == 0 {
			break
		}
		records, err := g.stampedPage(tx, j, at, int(n), false)
		if err != nil {
			return nil, err
		}
		if i := slices.IndexFunc(records, (*v.ClusterRecord).HasEvent); i >= 0 {
			return records[i], nil
		}
		at, unread = records[len(records)-1].GetPosition(), unread-uint64(len(records))
	}
	return nil, nil
}

// lastHeld finds the last version of a stream that the checkpoint has passed.
// It has passed version from.
func (g *gateway) lastHeld(tx fdb.ReadTransaction, j int, l lane, ref store.StreamRef, from uint64) (uint64, error) {
	raw := tx.Get(g.streamKey("head", ref)).MustGet()
	head, err := g.headNumber(raw)
	if err != nil || head < from {
		return 0, gap()
	}
	at, err := g.stamp(j, l.Position)
	if err != nil {
		return 0, gap()
	}
	// The checkpoint has often passed the head, so look there first.
	low, high := from, head
	for probe := head; low < high; probe = low + (high-low+1)/2 {
		stamps, err := g.positions(tx, ref, probe-1, 1, raw)
		if err != nil {
			return 0, err
		}
		if bytes.Compare(stamps[0].Bytes(), at.Bytes()) <= 0 {
			low = probe
		} else {
			high = probe - 1
		}
	}
	return low, nil
}

// ReadFailure returns an event the subscriber fails on.
func (c *client) ReadFailure(ctx context.Context, r *v.ReadFailureRequest) (*v.ReadFailureResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ReadFailure(ctx, c, r)
}

// ListParked returns one page of parked streams.
func (c *client) ListParked(ctx context.Context, r *v.ListParkedRequest) (*v.ListParkedResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ListParked(ctx, c, r)
}

// SkipFailure gives up on a failed event.
func (c *client) SkipFailure(ctx context.Context, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	if pos := r.GetPosition(); pos != "" {
		if _, _, err := c.place(pos); err != nil {
			return nil, c.refuse(ctx, err)
		}
	}
	return cellstate.SkipFailure(ctx, c, r)
}

// grantReader covers the events in (after, through]. An empty after is the start.
func (g *gateway) grantReader(tx fdb.Transaction, j int, bodies map[string]fdb.FutureByteSlice, after, through string) func(string) (*v.ClusterRecord, error) {
	return func(pos string) (*v.ClusterRecord, error) {
		s, err := g.stamp(j, pos)
		if err != nil {
			return nil, invalid()
		}
		at := s.Bytes()
		if end, err := g.stamp(j, through); err != nil || bytes.Compare(at, end.Bytes()) > 0 {
			return nil, invalid()
		}
		if after != "" {
			if start, err := g.stamp(j, after); err != nil || bytes.Compare(at, start.Bytes()) <= 0 {
				return nil, invalid()
			}
		}
		rec := new(v.ClusterRecord)
		body, ok := bodies[pos]
		if !ok {
			body = tx.Snapshot().Get(g.key(j, "log", s))
		}
		raw := body.MustGet()
		if raw == nil {
			return nil, invalid()
		}
		if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: g.key(j, "log", s), Value: raw}, rec); err != nil {
			return nil, err
		}
		// The head tells of a deletion before the event is gone. This
		// read conflicts with one that begins now.
		if !rec.HasEvent() || gone(tx.Get(g.streamKey("head", streamRef(rec))).MustGet()) {
			return nil, nil
		}
		return rec, nil
	}
}
