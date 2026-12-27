package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// restartLane retries everything at once, for a new generation.
const restartLane = `blocked_until=NULL,blocked_needs='',retry_at=CASE WHEN urdr_grants.parked>0 THEN clock_timestamp() END`

// firstRetry is cellstate.RetryAt for a lane g.
const firstRetry = `(SELECT CASE WHEN w.generation<g.epoch THEN clock_timestamp() ELSE w.at END FROM urdr_waits w
 WHERE w.shard=g.shard AND w.name=g.name AND w.grp='' ORDER BY w.generation,w.at LIMIT 1)`

// fullSince is cellstate.Lane.Filled for the limit $4. It counts the streams only
// when some are parked.
const fullSince = `CASE WHEN $4::int8>0 AND parked>=$4::int8 AND parked-(SELECT coalesce(sum(n::int8),0) FROM jsonb_each_text(needs) e(k,n))>=$4::int8
 THEN coalesce(full_since,clock_timestamp()) END`

// waits reads the first slots of a group of the index.
func waits(ctx context.Context, db stateReader, j int16, name, group string, n int) ([]cellstate.Slot, error) {
	rows, err := db.Query(ctx, `SELECT grp,generation,at,stream_type,stream_id FROM urdr_waits WHERE shard=$1 AND name=$2 AND grp=$3
 ORDER BY generation,at,stream_type,stream_id LIMIT $4`, j, name, group, n)
	return slots(rows, err)
}

// allWaits reads the index of a lane.
func allWaits(ctx context.Context, db stateReader, j int32, name string) ([]cellstate.Slot, error) {
	rows, err := db.Query(ctx, `SELECT grp,generation,at,stream_type,stream_id FROM urdr_waits WHERE shard=$1 AND name=$2`, j, name)
	return slots(rows, err)
}

func slots(rows pgx.Rows, err error) ([]cellstate.Slot, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (s cellstate.Slot, err error) {
		err = row.Scan(&s.Group, &s.Generation, &s.At, &s.Stream.Type, &s.Stream.ID)
		return s, err
	})
}

// parkedStreams returns the first streams of the index, those that anybody retries
// before the others.
func parkedStreams(ctx context.Context, db stateReader, j int16, name string, n int) ([]store.StreamRef, error) {
	rows, err := db.Query(ctx, `SELECT stream_type,stream_id FROM urdr_waits WHERE shard=$1 AND name=$2
 ORDER BY grp,generation,at,stream_type,stream_id LIMIT $3`, j, name, n)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (ref store.StreamRef, err error) {
		err = row.Scan(&ref.Type, &ref.ID)
		return ref, err
	})
}

// readParks looks up which of the streams are parked.
func readParks(ctx context.Context, db stateReader, j int16, name string, streams []store.StreamRef) (cellstate.Parks, error) {
	keys := make([]string, len(streams))
	for i, ref := range streams {
		keys[i] = cellstate.ParkedKey(name, ref)
	}
	entries, err := readState(ctx, db, int32(j), keys)
	if err != nil {
		return cellstate.Parks{}, err
	}
	return cellstate.ReadParks(slices.Collect(maps.Values(entries)))
}

// pullParked grants the held events of the streams that are due. It grants nothing when
// none is due after all.
func (c *cell) pullParked(ctx context.Context, tx pgx.Tx, r *v.PullDeliveryRequest, lane grantRow) (*v.PullDeliveryResponse, error) {
	name := r.GetSubscriber()
	streams, err := cellstate.Retry(cellstate.Lane{Needs: lane.needs}.Known(r.GetKnows()), lane.epoch, lane.now, func(group string, n int) ([]cellstate.Slot, error) {
		return waits(ctx, tx, lane.shard, name, group, n)
	})
	if err != nil || len(streams) == 0 {
		return nil, err
	}
	parks, err := readParks(ctx, tx, lane.shard, name, streams)
	if err != nil {
		return nil, err
	}
	records, catchUps, err := c.heldEvents(ctx, tx, lane, parks.Page(streams), parks)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(catchUps)
	if err != nil {
		return nil, err
	}
	var id string
	var pending cellstate.PendingEffects
	if err := tx.QueryRow(ctx, `UPDATE urdr_grants SET grant_id=coalesce(nullif($4,''),gen_random_uuid()::text),
 issued_at=clock_timestamp(),expires_at=clock_timestamp()+interval '10 seconds',end_seq=checkpoint,shard_turn=true,catch_up=$3
 WHERE name=$1 AND shard=$2 RETURNING grant_id,pending_effects`, name, lane.shard, raw, r.GetRequestId()).Scan(&id, &pending); err != nil {
		return nil, err
	}
	entries := make([]*v.StateEntry, len(catchUps))
	for i, c := range catchUps {
		entries[i] = parks.Entry(c.Stream)
	}
	grant := v.PullResponse_builder{GrantId: id, Records: records}.Build()
	d, err := cellstate.Delivery(grant, lane.epoch, entries, pending)
	if err != nil {
		return nil, err
	}
	d.SetParkRoom(uint32(len(catchUps))) // Their own.
	return d, nil
}

// heldEvents reads the unread events of the streams up to the checkpoint, one stream after
// the other, as far as they fit into one grant.
func (c *cell) heldEvents(ctx context.Context, tx pgx.Tx, lane grantRow, streams []store.StreamRef, parks cellstate.Parks) ([]*v.ClusterRecord, []cellstate.CatchUp, error) {
	const most = 256
	var types, ids []string
	var from []int64
	for _, ref := range streams {
		types, ids, from = append(types, ref.Type), append(ids, ref.ID), append(from, int64(parks.Next(ref)))
	}
	// One more event than a grant takes tells that there are others.
	rows, err := tx.Query(ctx, `WITH held AS (
 SELECT p.n,e.seq,e.version FROM unnest($2::text[],$3::text[],$4::int8[]) WITH ORDINALITY p(type,id,version,n)
 CROSS JOIN LATERAL (SELECT seq,version FROM urdr_events WHERE shard=$1 AND stream_type=p.type AND stream_id=p.id AND version>=p.version AND seq<=$5
 ORDER BY version LIMIT $6) e ORDER BY p.n,e.version LIMIT $6
)
SELECT e.shard, e.seq, e.stream_type, e.stream_id, e.version, e.event_case, e.data, e.recorded_at,
 e.command, e.run_id, e.caused_by, e.correlation_id, e.actor, e.trace_parent, coalesce(e.stored_at,e.recorded_at), e.epoch
 FROM held h JOIN urdr_events e ON e.shard=$1 AND e.seq=h.seq ORDER BY h.n,h.version`, lane.shard, types, ids, from, lane.checkpoint, most+1)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var records []*v.ClusterRecord
	var catchUps []cellstate.CatchUp
	var budget cellatomic.PageBudget
	for rows.Next() {
		rec, err := c.db.scanRecord(rows)
		if err != nil {
			return nil, nil, err
		}
		e, n := c.clusterRecord(rec), len(catchUps)
		again := n > 0 && catchUps[n-1].Stream == rec.Stream
		if len(records) == most || !budget.Add(e) {
			if again {
				catchUps[n-1].More = true
			}
			break
		}
		if !again {
			if n == len(streams) || rec.Stream != streams[n] || rec.Version != uint64(from[n]) {
				return nil, nil, heldMissing()
			}
			catchUps, n = append(catchUps, cellstate.CatchUp{Stream: rec.Stream, From: rec.Version}), n+1
		}
		records, catchUps[n-1].Through = append(records, e), rec.Version
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(records) == 0 {
		return nil, nil, heldMissing()
	}
	return records, catchUps, nil
}

func heldMissing() error {
	return connect.NewError(connect.CodeDataLoss, "parked stream has no unread events")
}

// settleGrant ends a grant and records what the acknowledgement says about
// failed events, while it holds the lane.
func (c *cell) settleGrant(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	name := r.GetSubscriber()
	if !validName(name) || !validName(r.GetGrantId()) || len(r.GetPark()) > 256 {
		return nil, invalidCellRequest()
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		s := cellstate.Settlement{Name: name, Request: r}
		var j int16
		var checkpoint, end uint64
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,epoch,catch_up,clock_timestamp(),pending_effects,needs FROM urdr_grants`+currentGrant+` FOR UPDATE`, name, r.GetGrantId()).
			Scan(&j, &checkpoint, &end, &s.Generation, &raw, &s.Now, &s.Effects, &s.Needs)
		if errors.Is(err, pgx.ErrNoRows) {
			return connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		if err != nil {
			return err
		}
		s.Now = s.Now.UTC()
		through := end
		if raw != nil {
			if err := json.Unmarshal(raw, &s.CatchUps); err != nil || len(s.CatchUps) == 0 {
				return connect.NewError(connect.CodeDataLoss, "invalid grant")
			}
			s.Read = c.eventReader(ctx, tx, j, 0, checkpoint)
			s.Pending = s.Read
		} else {
			if pos := r.GetThroughPosition(); pos != "" {
				rec, err := c.eventReader(ctx, tx, j, checkpoint, end)(pos)
				if err != nil {
					return err
				}
				if rec == nil {
					return connect.NewError(connect.CodeAborted, "grant position deleted")
				}
				key, err := c.eventKey(pos)
				if err != nil {
					return err
				}
				through = key.seq
			} else if r.HasBlocked() {
				through = checkpoint
			}
			s.Read = c.eventReader(ctx, tx, j, checkpoint, through)
			s.Pending = c.eventReader(ctx, tx, j, through, end)
			s.Moved = through > checkpoint
		}
		if s.Current, err = readState(ctx, tx, int32(j), s.Keys()); err != nil {
			return err
		}
		changes, err := s.Changes()
		if err != nil {
			return err
		}
		skips, err := s.OperatorSkips()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE urdr_grants SET checkpoint=$3,grant_id=NULL,end_seq=NULL,expires_at=NULL,catch_up=NULL,operator_skips=operator_skips+$4 WHERE name=$1 AND shard=$2`, name, j, through, skips); err != nil || len(changes) == 0 {
			return err
		}
		return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.AckResponse{}, nil
}

// eventReader reads the events of a shard in (after, end], without deleted ones.
func (c *cell) eventReader(ctx context.Context, tx pgx.Tx, j int16, after, end uint64) func(string) (*v.ClusterRecord, error) {
	return func(pos string) (*v.ClusterRecord, error) {
		key, err := c.eventKey(pos)
		if err != nil {
			return nil, err
		}
		if key.shard != j || key.seq <= after || key.seq > end {
			return nil, invalidCellRequest()
		}
		b := v.ClusterRecord_builder{Position: pos}
		var event v.DecidedEvent_builder
		err = tx.QueryRow(ctx, `SELECT stream_type,stream_id,version,event_case FROM urdr_events e WHERE shard=$1 AND seq=$2 AND NOT `+erasingEvent, j, key.seq).Scan(&b.StreamType, &b.StreamId, &b.Version, &event.EventCase)
		b.Event = event.Build()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return b.Build(), nil
	}
}

// holds reports whether an acknowledged event waits in a parked stream.
func holds(ctx context.Context, tx pgx.Tx, name string, key eventKey) (bool, error) {
	var rec v.ClusterRecord_builder
	err := tx.QueryRow(ctx, `SELECT stream_type,stream_id,version FROM urdr_events WHERE shard=$1 AND seq=$2`, key.shard, key.seq).Scan(&rec.StreamType, &rec.StreamId, &rec.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	k := cellstate.ParkedKey(name, store.StreamRef{Type: rec.StreamType, ID: rec.StreamId})
	entries, err := readState(ctx, tx, int32(key.shard), []string{k})
	if err != nil || entries[k] == nil {
		return false, err
	}
	parks, err := cellstate.ReadParks([]*v.StateEntry{entries[k]})
	if err != nil {
		return false, err
	}
	return parks.Unread(rec.Build()), nil
}

// addHeld counts the unread events of parked streams, and shows the first of each.
func (c *cell) addHeld(ctx context.Context, tx pgx.Tx, name string, l *laneStanding, s *cellstate.Standing) error {
	streams, err := parkedStreams(ctx, tx, l.shard, name, cellstate.MaxStanding(c.Shards()))
	if err != nil {
		return err
	}
	parks, err := readParks(ctx, tx, l.shard, name, streams)
	if err != nil {
		return err
	}
	l.behind += s.Parks(parks, l.Lane)
	var types, ids []string
	var next []int64
	_ = parks.Each(func(ref store.StreamRef, version uint64) error {
		types, ids, next = append(types, ref.Type), append(ids, ref.ID), append(next, int64(version))
		return nil
	})
	var n uint64
	var oldest *time.Time
	var seq *uint64
	if err := tx.QueryRow(ctx, `SELECT count(*),min(e.recorded_at),(array_agg(e.seq ORDER BY e.recorded_at,e.seq))[1]
 FROM unnest($2::text[],$3::text[],$4::int8[]) p(type,id,next) JOIN urdr_events e
 ON e.shard=$1 AND e.stream_type=p.type AND e.stream_id=p.id AND e.version>=p.next AND e.seq<=$5`, l.shard, types, ids, next, l.checkpoint).Scan(&n, &oldest, &seq); err != nil {
		return err
	}
	l.behind += n
	if seq != nil {
		s.Event(c.at(l.shard, *seq), *oldest)
	}
	return nil
}

// unstartedFailed lists the shards on which name starts after a subscriber with
// parked streams.
func unstartedFailed(ctx context.Context, tx pgx.Tx, name, from string) ([]int16, error) {
	rows, err := tx.Query(ctx, `SELECT f.shard FROM urdr_grants f LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=f.shard
 WHERE f.name=$2 AND (f.parked>0 OR f.failed) AND coalesce(g.unstarted,true) ORDER BY f.shard`, name, from)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int16])
}

// ReadFailure returns an event the subscriber fails on.
func (c *cell) ReadFailure(ctx context.Context, r *v.ReadFailureRequest) (*v.ReadFailureResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ReadFailure(ctx, c, r)
}

// ListParked returns one page of parked streams.
func (c *cell) ListParked(ctx context.Context, r *v.ListParkedRequest) (*v.ListParkedResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ListParked(ctx, c, r)
}

// SkipFailure gives up on a failed event.
func (c *cell) SkipFailure(ctx context.Context, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	if pos := r.GetPosition(); pos != "" {
		if _, err := c.eventKey(pos); err != nil {
			return nil, c.refuse(ctx, err)
		}
	}
	return cellstate.SkipFailure(ctx, c, r)
}
