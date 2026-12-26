package foundationdb

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// parkRows starts a read of a subscriber's parked streams on one shard. Every
// change to them also writes the lane, so its conflict read covers them. Only
// the deletion of a stream removes one alone, and leaves the lane counting too
// many. See cellstate.Lane for how long.
func (g *gateway) parkRows(tx fdb.ReadTransaction, j int, name string) fdb.RangeResult {
	return tx.GetRange(statePrefix(g.key(j, "state", cellstate.ParkedRoot(name))), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
}

// recount corrects a lane that still counts streams deleted since. Every pull
// that gets past the lane, and every acknowledgement that takes the next events,
// has read the entries and calls it.
func (l *lane) recount(p cellstate.Parks, now time.Time) {
	if l.Parked = p.Len(); l.Parked == 0 {
		l.RetryAt, l.LaterAt = time.Time{}, time.Time{}
	}
	l.Lane = l.Filled(now)
}

// anyParked looks for one entry. The lane counts at least the streams that are
// parked, so only a lane that counts some has to be looked at. With relyOn it
// needs no other conflict: only a parked stream adds an entry, which calls
// setBack.
func (g *gateway) anyParked(tx fdb.ReadTransaction, j int, name string) bool {
	return len(tx.GetRange(statePrefix(g.key(j, "state", cellstate.ParkedRoot(name))), fdb.RangeOptions{Limit: 1}).GetSliceOrPanic()) > 0
}

func (g *gateway) parks(tx fdb.ReadTransaction, j int, rows fdb.RangeResult) (cellstate.Parks, error) {
	var entries []*v.StateEntry
	for _, row := range rows.GetSliceOrPanic() {
		e, err := g.stateRow(tx, j, row)
		if err != nil {
			return cellstate.Parks{}, err
		}
		entries = append(entries, e)
	}
	return cellstate.ReadParks(entries)
}

// heldPage reads up to limit events of a parked stream from version from
// through the shard checkpoint. It reports whether more are held.
func (g *gateway) heldPage(tx fdb.ReadTransaction, j int, l lane, ref store.StreamRef, from uint64, limit int) ([]*v.ClusterRecord, bool, error) {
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
	more := len(stamps) > limit
	stamps = stamps[:min(len(stamps), limit)]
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
			return records, true, nil
		}
		rec := new(v.ClusterRecord)
		epoch, ok := decodeEvent(data, rec)
		if !ok || streamRef(rec) != ref || rec.GetVersion() != from+uint64(i) {
			return nil, false, gap()
		}
		if err := g.checkEpoch(j, stamps[i].Bytes(), epoch); err != nil {
			return nil, false, err
		}
		rec.SetPosition(g.position(j, stamps[i].Bytes()))
		records = append(records, rec)
	}
	if len(records) == 0 {
		return nil, false, gap()
	}
	return records, more, nil
}

// reserveParked grants the held events of a stream that is due.
func (g *gateway) reserveParked(tx fdb.Transaction, name string, j int, l lane, parks cellstate.Parks, ref store.StreamRef) (*v.PullDeliveryResponse, error) {
	from := parks.Next(ref)
	records, more, err := g.heldPage(tx.Snapshot(), j, l, ref, from, widePageSize)
	if err != nil {
		return nil, err
	}
	// The deletion of the stream does not write the lane.
	if err := tx.AddReadConflictKey(g.key(j, "state", cellstate.ParkedKey(name, ref))); err != nil {
		return nil, err
	}
	l.ShardTurn = true
	p := g.issue(tx, name, j, &l, grantToken{
		Start: l.Position, Stop: l.Position, After: l.Checkpoint, End: l.Checkpoint,
		CatchUp: &cellstate.CatchUp{Stream: ref, From: from, Through: from + uint64(len(records)) - 1, More: more},
	}, records)
	out, err := g.delivery(tx, j, name, l, p, parks.Entry(ref))
	if err == nil {
		out.SetParkRoom(1) // Its own.
	}
	return out, err
}

// settle records what an acknowledgement says about failed events. The caller
// has conflict-read the lane, ended its grant and written it. That l has the
// new checkpoint.
func (g *gateway) settle(tx fdb.Transaction, ticket grantToken, l lane, r *v.AckRequest) error {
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
		Effects: l.Effects, Name: ticket.Subscriber, Generation: l.Epoch, Now: g.clockNow().UTC(), Request: r,
		CatchUp: ticket.CatchUp, Moved: l.Checkpoint > ticket.After,
		Read: g.grantReader(tx, j, bodies, ticket.Start, l.Position), Pending: g.grantReader(tx, j, bodies, l.Position, ticket.Stop),
	}
	if s.CatchUp != nil {
		s.Read = g.grantReader(tx, j, bodies, "", l.Position)
	}
	current, err := g.readState(tx, j, []string{s.Key()})
	if err != nil {
		return err
	}
	s.Current = current[0]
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
	l.Failed, l.BlockedUntil, l.BlockedLater = written.Failed, written.BlockedUntil, written.BlockedLater
	return nil
}

// held counts the unread events of parked streams, and shows the first of each.
// The versions of a stream count its events, so a long backlog
// costs a few reads.
func (g *gateway) held(tx fdb.ReadTransaction, j int, parks cellstate.Parks, l lane, show func(string, time.Time)) (n uint64, err error) {
	err = parks.Each(func(ref store.StreamRef, next uint64) error {
		last, err := g.lastHeld(tx, j, l, ref, next)
		if err != nil {
			return err
		}
		first, _, err := g.heldPage(tx, j, l, ref, next, 1)
		if err != nil {
			return err
		}
		show(first[0].GetPosition(), time.UnixMicro(first[0].GetRecordedMicros()))
		n += last - next + 1
		return nil
	})
	return n, err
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
