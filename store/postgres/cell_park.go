package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// restartLane retries everything at once, for a new generation.
const restartLane = `blocked_until=NULL,blocked_later=false,later_at=NULL,retry_at=CASE WHEN urdr_grants.parked>0 THEN clock_timestamp() END`

// fullSince is cellstate.Lane.Filled.
func fullSince(limit, parked string) string {
	return `CASE WHEN ` + limit + `>0 AND ` + parked + `>=` + limit + ` THEN coalesce(full_since,clock_timestamp()) END`
}

func readParks(ctx context.Context, db stateReader, j int16, name string) (cellstate.Parks, error) {
	root := cellstate.ParkedRoot(name)
	// The root ends in a slash, and '0' is the next character.
	rows, err := db.Query(ctx, `SELECT key,version,value FROM urdr_cell_state WHERE shard=$1 AND key>$2 AND key<$3`, j, root, root[:len(root)-1]+"0")
	if err != nil {
		return cellstate.Parks{}, err
	}
	defer rows.Close()
	var entries []*v.StateEntry
	for rows.Next() {
		var e v.StateEntry_builder
		if err := rows.Scan(&e.Key, &e.Version, &e.Value); err != nil {
			return cellstate.Parks{}, err
		}
		entries = append(entries, e.Build())
	}
	if err := rows.Err(); err != nil {
		return cellstate.Parks{}, err
	}
	return cellstate.ReadParks(entries)
}

// pullParked grants the held events of a stream that is due.
func (c *cell) pullParked(ctx context.Context, tx pgx.Tx, r *v.PullDeliveryRequest, lane grantRow, parks cellstate.Parks, ref store.StreamRef) (*v.PullDeliveryResponse, error) {
	from := parks.Next(ref)
	rows, err := tx.Query(ctx, `SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
 command, run_id, caused_by, correlation_id, actor, trace_parent, coalesce(stored_at,recorded_at), epoch
 FROM urdr_events WHERE shard=$1 AND stream_type=$2 AND stream_id=$3 AND version>=$4 AND seq<=$5 ORDER BY version LIMIT 257`, lane.shard, ref.Type, ref.ID, from, lane.checkpoint)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	catchUp := cellstate.CatchUp{Stream: ref, From: from}
	var records []*v.ClusterRecord
	var budget cellatomic.PageBudget
	for rows.Next() {
		rec, err := c.db.scanRecord(rows)
		if err != nil {
			return nil, err
		}
		e := c.clusterRecord(rec)
		if len(records) == 256 || !budget.Add(e) {
			catchUp.More = true
			break
		}
		records, catchUp.Through = append(records, e), rec.Version
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(records) == 0 || records[0].GetVersion() != from {
		return nil, connect.NewError(connect.CodeDataLoss, "parked stream has no unread events")
	}
	raw, err := json.Marshal(catchUp)
	if err != nil {
		return nil, err
	}
	var id string
	var pending cellstate.PendingEffects
	if err := tx.QueryRow(ctx, `UPDATE urdr_grants SET grant_id=coalesce(nullif($4,''),gen_random_uuid()::text),
 issued_at=clock_timestamp(),expires_at=clock_timestamp()+interval '10 seconds',end_seq=checkpoint,shard_turn=true,catch_up=$3
 WHERE name=$1 AND shard=$2 RETURNING grant_id,pending_effects`, r.GetSubscriber(), lane.shard, raw, r.GetRequestId()).Scan(&id, &pending); err != nil {
		return nil, err
	}
	grant := v.PullResponse_builder{GrantId: id, Records: records}.Build()
	d, err := cellstate.Delivery(grant, lane.epoch, parks.Entry(ref), pending)
	if err != nil {
		return nil, err
	}
	d.SetParkRoom(1) // Its own.
	return d, nil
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
		err := tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,epoch,catch_up,clock_timestamp(),pending_effects FROM urdr_grants`+currentGrant+` FOR UPDATE`, name, r.GetGrantId()).
			Scan(&j, &checkpoint, &end, &s.Generation, &raw, &s.Now, &s.Effects)
		if errors.Is(err, pgx.ErrNoRows) {
			return connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		if err != nil {
			return err
		}
		s.Now = s.Now.UTC()
		through := end
		if raw != nil {
			if err := json.Unmarshal(raw, &s.CatchUp); err != nil {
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
		current, err := readState(ctx, tx, int32(j), []string{s.Key()})
		if err != nil {
			return err
		}
		s.Current = current[s.Key()]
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
	parks, err := readParks(ctx, tx, l.shard, name)
	if err != nil {
		return err
	}
	s.Parks(parks)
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
