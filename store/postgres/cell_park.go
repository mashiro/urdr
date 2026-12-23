package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// restartLane retries everything at once, for a new generation.
const restartLane = `blocked_until=NULL,retry_at=CASE WHEN urdr_grants.parked>0 THEN clock_timestamp() END`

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
func (c *cell) pullParked(ctx context.Context, tx pgx.Tx, name string, lane grantRow, parks cellstate.Parks, ref store.StreamRef) (*v.PullDeliveryResponse, error) {
	from := parks.Next(ref)
	rows, err := tx.Query(ctx, `SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
 command, run_id, caused_by, correlation_id, actor, trace_parent, coalesce(stored_at,recorded_at)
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
	if err := tx.QueryRow(ctx, `UPDATE urdr_grants SET grant_id=gen_random_uuid()::text,
 issued_at=clock_timestamp(),expires_at=clock_timestamp()+interval '10 seconds',end_seq=checkpoint,shard_turn=true,catch_up=$3
 WHERE name=$1 AND shard=$2 RETURNING grant_id`, name, lane.shard, raw).Scan(&id); err != nil {
		return nil, err
	}
	keys := make([]string, len(records))
	for i, e := range records {
		keys[i] = cellstate.SkipKey(name, e.GetPosition())
	}
	skips, err := readState(ctx, tx, int32(lane.shard), keys)
	if err != nil {
		return nil, err
	}
	grant := v.PullResponse_builder{GrantId: id, Records: records}.Build()
	d, err := cellstate.Delivery(grant, lane.epoch, parks.Entry(ref), func(pos string) bool { return skips[cellstate.SkipKey(name, pos)] != nil })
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
		err := tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,epoch,catch_up,clock_timestamp() FROM urdr_grants`+currentGrant+` FOR UPDATE`, name, r.GetGrantId()).
			Scan(&j, &checkpoint, &end, &s.Generation, &raw, &s.Now)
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
				through = key.Seq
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
		if _, err := tx.Exec(ctx, `UPDATE urdr_grants SET checkpoint=$3,grant_id=NULL,end_seq=NULL,expires_at=NULL,catch_up=NULL WHERE name=$1 AND shard=$2`, name, j, through); err != nil || len(changes) == 0 {
			return err
		}
		return applyStateTx(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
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
		if key.Shard != j || key.Seq <= after || key.Seq > end {
			return nil, invalidCellRequest()
		}
		b := v.ClusterRecord_builder{Position: pos}
		err = tx.QueryRow(ctx, `SELECT stream_type,stream_id,version FROM urdr_events WHERE shard=$1 AND seq=$2`, j, key.Seq).Scan(&b.StreamType, &b.StreamId, &b.Version)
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
func (c *cell) holds(ctx context.Context, name string, key store.EventKey) (bool, error) {
	var rec v.ClusterRecord_builder
	err := c.db.pool.QueryRow(ctx, `SELECT stream_type,stream_id,version FROM urdr_events WHERE shard=$1 AND seq=$2`, key.Shard, key.Seq).Scan(&rec.StreamType, &rec.StreamId, &rec.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	k := cellstate.ParkedKey(name, store.StreamRef{Type: rec.StreamType, ID: rec.StreamId})
	entries, err := readState(ctx, c.db.pool, int32(key.Shard), []string{k})
	if err != nil || entries[k] == nil {
		return false, err
	}
	parks, err := cellstate.ReadParks([]*v.StateEntry{entries[k]})
	if err != nil {
		return false, err
	}
	return parks.Unread(rec.Build()), nil
}

// addHeld counts the unread events of parked streams and dates the oldest.
func (c *cell) addHeld(ctx context.Context, p *urdr.Progress) error {
	rows, err := c.db.pool.Query(ctx, `SELECT shard,checkpoint FROM urdr_grants WHERE name=$1 AND parked>0`, p.Name)
	if err != nil {
		return err
	}
	type lane struct {
		Shard      int16
		Checkpoint uint64
	}
	lanes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lane])
	if err != nil {
		return err
	}
	for _, l := range lanes {
		parks, err := readParks(ctx, c.db.pool, l.Shard, p.Name)
		if err != nil {
			return err
		}
		var types, ids []string
		var next []int64
		_ = parks.Each(func(ref store.StreamRef, version uint64) error {
			types, ids, next = append(types, ref.Type), append(ids, ref.ID), append(next, int64(version))
			return nil
		})
		var n uint64
		var oldest *time.Time
		if err := c.db.pool.QueryRow(ctx, `SELECT count(*),min(e.recorded_at)
 FROM unnest($2::text[],$3::text[],$4::int8[]) p(type,id,next) JOIN urdr_events e
 ON e.shard=$1 AND e.stream_type=p.type AND e.stream_id=p.id AND e.version>=p.next AND e.seq<=$5`, l.Shard, types, ids, next, l.Checkpoint).Scan(&n, &oldest); err != nil {
			return err
		}
		p.Behind += n
		if oldest != nil {
			p.Lag = max(p.Lag, time.Since(*oldest))
		}
	}
	return nil
}

// unstartedParked lists the shards on which name starts after a subscriber with
// parked streams.
func unstartedParked(ctx context.Context, tx pgx.Tx, name, from string) ([]int16, error) {
	rows, err := tx.Query(ctx, `SELECT f.shard FROM urdr_grants f LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=f.shard
 WHERE f.name=$2 AND f.parked>0 AND coalesce(g.unstarted,true) ORDER BY f.shard`, name, from)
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
	return cellstate.SkipFailure(ctx, c, r)
}

// SkipEvent gives up on an event of a grant.
func (c *cell) SkipEvent(ctx context.Context, r *v.SkipEventRequest) (*v.SkipEventResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.SkipEvent(ctx, c, r)
}

// ListSkipped returns one page of skipped events.
func (c *cell) ListSkipped(ctx context.Context, r *v.ListSkippedRequest) (*v.ListSkippedResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ListSkipped(ctx, c, r)
}

// ReadSkipped looks up one skipped event.
func (c *cell) ReadSkipped(ctx context.Context, r *v.ReadSkippedRequest) (*v.ReadSkippedResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ReadSkipped(ctx, c, r)
}

// ClaimRetry claims a skipped event for a retry.
func (c *cell) ClaimRetry(ctx context.Context, r *v.ClaimRetryRequest) (*v.ClaimRetryResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ClaimRetry(ctx, c, r)
}

// FinishRetry ends a claimed retry.
func (c *cell) FinishRetry(ctx context.Context, r *v.FinishRetryRequest) (*v.FinishRetryResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.FinishRetry(ctx, c, r)
}

// ForgetRetry removes an event whose retry succeeded.
func (c *cell) ForgetRetry(ctx context.Context, r *v.ForgetRetryRequest) (*v.ForgetRetryResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	return cellstate.ForgetRetry(ctx, c, r)
}
