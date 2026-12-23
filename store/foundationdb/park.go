package foundationdb

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// parkRows starts a read of a subscriber's parked streams on one shard. Every
// change to them also writes the lane, so its conflict read covers them.
func (g *gateway) parkRows(tx fdb.ReadTransaction, j int, name string) fdb.RangeResult {
	prefix := g.key(j, "state", cellstate.ParkedRoot(name))
	// The prefix ends before the terminator of the tuple string.
	rng, err := fdb.PrefixRange(prefix[:len(prefix)-1])
	if err != nil {
		panic(err)
	}
	return tx.GetRange(rng, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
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
		if proto.Unmarshal(checkedBody(data), rec) != nil || streamRef(rec) != ref || rec.GetVersion() != from+uint64(i) {
			return nil, false, gap()
		}
		rec.SetPosition(g.token(j, stamps[i].Bytes()))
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
	// read covers the events in (after, through]. An empty after is the start.
	read := func(after, through string) func(string) (*v.ClusterRecord, error) {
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
			if !rec.HasEvent() || string(tx.Get(g.streamKey("head", streamRef(rec))).MustGet()) == deletedHead {
				return nil, nil
			}
			return rec, nil
		}
	}
	s := cellstate.Settlement{
		Name: ticket.Subscriber, Generation: l.Epoch, Now: g.clockNow().UTC(), Request: r,
		CatchUp: ticket.CatchUp, Moved: l.Checkpoint > ticket.After,
		Read: read(ticket.Start, l.Position), Pending: read(l.Position, ticket.Stop),
	}
	if s.CatchUp != nil {
		s.Read = read("", l.Position)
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
	_, err = g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	return err
}

// held counts the unread events of parked streams and dates the oldest. The
// versions of a stream count its events, so a long backlog costs a few reads.
func (g *gateway) held(tx fdb.ReadTransaction, j int, name string, l lane) (n uint64, oldest time.Time, err error) {
	parks, err := g.parks(tx, j, g.parkRows(tx, j, name))
	if err != nil {
		return 0, time.Time{}, err
	}
	oldest = time.Now()
	err = parks.Each(func(ref store.StreamRef, next uint64) error {
		last, err := g.lastHeld(tx, j, l, ref, next)
		if err != nil {
			return err
		}
		first, _, err := g.heldPage(tx, j, l, ref, next, 1)
		if err != nil {
			return err
		}
		if at := time.UnixMicro(first[0].GetRecordedMicros()); at.Before(oldest) {
			oldest = at
		}
		n += last - next + 1
		return nil
	})
	return n, oldest, err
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
	return cellstate.SkipFailure(ctx, c, r)
}

// SkipEvent gives up on an event of a grant.
func (c *client) SkipEvent(ctx context.Context, r *v.SkipEventRequest) (*v.SkipEventResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.SkipEvent(ctx, c, r)
}

// ListSkipped returns one page of skipped events.
func (c *client) ListSkipped(ctx context.Context, r *v.ListSkippedRequest) (*v.ListSkippedResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ListSkipped(ctx, c, r)
}

// ReadSkipped looks up one skipped event.
func (c *client) ReadSkipped(ctx context.Context, r *v.ReadSkippedRequest) (*v.ReadSkippedResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ReadSkipped(ctx, c, r)
}

// ClaimRetry claims a skipped event for a retry.
func (c *client) ClaimRetry(ctx context.Context, r *v.ClaimRetryRequest) (*v.ClaimRetryResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ClaimRetry(ctx, c, r)
}

// FinishRetry ends a claimed retry.
func (c *client) FinishRetry(ctx context.Context, r *v.FinishRetryRequest) (*v.FinishRetryResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.FinishRetry(ctx, c, r)
}

// ForgetRetry removes an event whose retry succeeded.
func (c *client) ForgetRetry(ctx context.Context, r *v.ForgetRetryRequest) (*v.ForgetRetryResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	return cellstate.ForgetRetry(ctx, c, r)
}
