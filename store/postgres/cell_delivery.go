package postgres

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

func (c *cell) seed(ctx context.Context, name string, latest bool) error {
	_, err := c.db.pool.Exec(ctx, `INSERT INTO urdr_grants(name,shard,checkpoint)
 SELECT $1,shard,CASE WHEN $2 THEN seq ELSE 0 END FROM urdr_shards
 WHERE NOT EXISTS (SELECT FROM urdr_grants WHERE name=$1)
 ORDER BY shard ON CONFLICT DO NOTHING`, name, latest)
	return err
}

// Lock only the candidate subscriber lane. Appends never wait for a handler
// and multiple workers can lease distinct shards of the same subscription.
const claimLane = `
WITH candidate AS (
 SELECT g.shard, s.seq FROM urdr_grants g JOIN urdr_shards s USING(shard)
 WHERE g.name=$1 AND NOT g.paused AND g.checkpoint<s.seq
 AND (g.grant_id IS NULL OR g.expires_at<=clock_timestamp())
 ORDER BY g.issued_at NULLS FIRST,g.shard
 LIMIT 1 FOR UPDATE OF g SKIP LOCKED
)
UPDATE urdr_grants g SET grant_id=gen_random_uuid()::text,
 issued_at=clock_timestamp(), expires_at=clock_timestamp()+interval '10 seconds',
 end_seq=least(candidate.seq,g.checkpoint+256)
FROM candidate WHERE g.name=$1 AND g.shard=candidate.shard
RETURNING g.grant_id,g.shard,g.checkpoint,g.end_seq`

func (c *cell) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	name := r.GetSubscriber()
	if !validName(name) {
		return nil, invalidCellRequest()
	}
	if err := c.seed(ctx, name, false); err != nil {
		return nil, storageError(err)
	}
	var id string
	var j int16
	var after, end uint64
	err := c.db.pool.QueryRow(ctx, claimLane, name).Scan(&id, &j, &after, &end)
	if errors.Is(err, pgx.ErrNoRows) {
		return &v.PullResponse{}, nil
	}
	if err != nil {
		return nil, storageError(err)
	}
	records, err := c.page(ctx, j, after, end, "")
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build())
		if err != nil {
			return nil, err
		}
		return &v.PullResponse{}, nil
	}
	return v.PullResponse_builder{GrantId: id, Records: records}.Build(), nil
}

func (c *cell) updateGrant(ctx context.Context, query, name, id string) error {
	if !validName(name) || !validName(id) {
		return invalidCellRequest()
	}
	result, err := c.db.pool.Exec(ctx, query, name, id)
	if err != nil {
		return storageError(err)
	}
	if result.RowsAffected() != 1 {
		return connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	return nil
}

const currentGrant = ` WHERE name=$1 AND grant_id=$2 AND expires_at>clock_timestamp()`

func (c *cell) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	err := c.updateGrant(ctx, `UPDATE urdr_grants SET expires_at=clock_timestamp()+interval '10 seconds'`+currentGrant+
		` AND issued_at>clock_timestamp()-interval '5 minutes'`, r.GetSubscriber(), r.GetGrantId())
	if err != nil {
		return nil, err
	}
	return v.RenewGrantResponse_builder{GrantId: r.GetGrantId()}.Build(), nil
}

func (c *cell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	err := c.updateGrant(ctx, `UPDATE urdr_grants SET checkpoint=end_seq,grant_id=NULL,end_seq=NULL,expires_at=NULL`+currentGrant, r.GetSubscriber(), r.GetGrantId())
	if err != nil {
		return nil, err
	}
	return &v.AckResponse{}, nil
}

func (c *cell) eventKey(position string) (store.EventKey, error) {
	if _, err := c.ShardOf(position); err != nil {
		return store.EventKey{}, err
	}
	key, err := store.ParseEventKey(position)
	if err != nil || key.Seq > math.MaxInt64 {
		return store.EventKey{}, invalidCellRequest()
	}
	return key, nil
}

func (c *cell) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	return cellatomic.Passed(ctx, r, c.passedOne)
}

func (c *cell) passedOne(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	key, err := c.eventKey(r.GetToken())
	if err != nil {
		return nil, err
	}
	var head, ack uint64
	err = c.db.pool.QueryRow(ctx, `SELECT s.seq,coalesce(g.checkpoint,0) FROM urdr_shards s
 LEFT JOIN urdr_grants g ON g.shard=s.shard AND g.name=$1 WHERE s.shard=$2`, r.GetSubscriber(), key.Shard).Scan(&head, &ack)
	if err != nil {
		return nil, storageError(err)
	}
	if key.Seq > head {
		return nil, invalidCellRequest()
	}
	return v.PassedResponse_builder{Passed: ack >= key.Seq}.Build(), nil
}

func (c *cell) SubscriberProgress(ctx context.Context, names []string) ([]urdr.Progress, error) {
	rows, err := c.db.pool.Query(ctx, `SELECT n.name,sum(s.seq)::bigint,sum(s.seq-coalesce(g.checkpoint,0))::bigint,coalesce(bool_or(g.paused),false),min(e.recorded_at)
 FROM unnest($1::text[]) WITH ORDINALITY n(name,i) CROSS JOIN urdr_shards s
 LEFT JOIN urdr_grants g ON g.name=n.name AND g.shard=s.shard
 LEFT JOIN urdr_events e ON e.shard=s.shard AND e.seq=coalesce(g.checkpoint,0)+1
 GROUP BY n.i,n.name ORDER BY n.i`, names)
	if err != nil {
		return nil, storageError(err)
	}
	defer rows.Close()
	var out []urdr.Progress
	for rows.Next() {
		p := urdr.Progress{Source: c.source}
		var oldest *time.Time
		if err := rows.Scan(&p.Name, &p.TotalEvents, &p.Behind, &p.Paused, &oldest); err != nil {
			return nil, storageError(err)
		}
		if oldest != nil {
			p.Lag = max(0, time.Since(*oldest))
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (c *cell) CaptureReplay(ctx context.Context, r *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error) {
	if typ := r.GetStreamType(); typ != "" && !slices.Contains(c.types, typ) {
		return nil, invalidCellRequest()
	}
	heads, err := c.db.ShardHeads(ctx)
	if err != nil {
		return nil, storageError(err)
	}
	var cuts []*v.ReplayCut
	for j, seq := range heads {
		if seq == 0 {
			continue
		}
		end := store.ScopePosition(c.source, store.EventKey{Shard: int16(j), Seq: seq}.String())
		cuts = append(cuts, v.ReplayCut_builder{Source: c.source, Shard: int32(j), EndPosition: end}.Build())
	}
	return v.CaptureReplayResponse_builder{Cuts: cuts}.Build(), nil
}

// page scans at most 256 sequence numbers, including other stream types
// and holes left by deleted streams.
func (c *cell) page(ctx context.Context, j int16, after, end uint64, typ string) ([]*v.ClusterRecord, error) {
	raw, err := c.db.ReadShardAfter(ctx, j, after, int(end-after))
	if err != nil {
		return nil, storageError(err)
	}
	var records []*v.ClusterRecord
	for _, rec := range raw {
		if rec.Seq > end {
			break
		}
		if typ == "" || rec.Stream.Type == typ {
			records = append(records, c.clusterRecord(rec))
		}
	}
	return records, nil
}

func (c *cell) ReadReplay(ctx context.Context, r *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	typ := r.GetStreamType()
	if r.GetSource() != c.source || typ != "" && !slices.Contains(c.types, typ) {
		return nil, invalidCellRequest()
	}
	end, err := c.eventKey(r.GetEndPosition())
	if err != nil || int32(end.Shard) != r.GetShard() {
		return nil, invalidCellRequest()
	}
	var after uint64
	if r.GetAfterPosition() != "" {
		key, err := c.eventKey(r.GetAfterPosition())
		if err != nil || key.Shard != end.Shard {
			return nil, invalidCellRequest()
		}
		after = key.Seq
	}
	if after >= end.Seq {
		return v.ReadReplayResponse_builder{NextPosition: r.GetEndPosition(), Done: true}.Build(), nil
	}
	limit := uint64(r.GetLimit())
	if limit == 0 || limit > 256 {
		limit = 256
	}
	stop := min(end.Seq, after+limit)
	records, err := c.page(ctx, end.Shard, after, stop, typ)
	if err != nil {
		return nil, err
	}
	next := store.ScopePosition(c.source, store.EventKey{Shard: end.Shard, Seq: stop}.String())
	return v.ReadReplayResponse_builder{Records: records, NextPosition: next, Done: stop == end.Seq}.Build(), nil
}

func (c *cell) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	if err := c.seed(ctx, r.GetSubscriber(), r.GetFromNow()); err != nil {
		return nil, storageError(err)
	}
	return &v.StartSubscriberResponse{}, nil
}

func (c *cell) PauseSubscriber(ctx context.Context, r *v.PauseSubscriberRequest) (*v.PauseSubscriberResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, `INSERT INTO urdr_grants(name,shard,paused)
 SELECT $1,shard,$2 FROM urdr_shards WHERE $2 OR EXISTS(SELECT FROM urdr_grants WHERE name=$1) ORDER BY shard
 ON CONFLICT(name,shard) DO UPDATE SET paused=excluded.paused WHERE urdr_grants.paused<>excluded.paused`, r.GetSubscriber(), r.GetPaused())
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			return connect.NewError(connect.CodeFailedPrecondition, "subscriber already in requested state")
		}
		return applyStateTx(ctx, tx, cellstate.Control(r.GetSubscriber(), r.GetActor(), r.GetPaused()))
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.PauseSubscriberResponse{}, nil
}
