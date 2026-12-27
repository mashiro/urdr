package postgres

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
)

func (c *cell) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := cellatomic.CheckDelete(r); err != nil {
		return nil, err
	}
	ref := cellatomic.Ref(r)
	err := c.db.deleteStream(ctx, ref, c, func(tx pgx.Tx) error {
		shard := c.db.shard(ref)
		var last int64
		err := tx.QueryRow(ctx, "SELECT coalesce(MAX(seq),0) FROM urdr_events WHERE shard=$1 AND stream_type=$2 AND stream_id=$3", shard, ref.Type, ref.ID).Scan(&last)
		if err != nil || last == 0 {
			return err
		}
		return c.checkSubscribers(ctx, tx, r, shard, last)
	})
	if err != nil {
		if errors.Is(err, errTablesInUse) {
			return nil, connect.NewError(connect.CodeUnavailable, "stream not deleted: another transaction keeps the tables of urdr locked").WithCause(err)
		}
		return nil, emissionError(err)
	}
	c.nextSweep.Store(0)
	return &v.DeleteStreamResponse{}, nil
}

func (c *cell) checkSubscribers(ctx context.Context, tx pgx.Tx, r *v.DeleteStreamRequest, shard int16, last int64) error {
	unread := cellatomic.NewUnread(r)
	rows, err := tx.Query(ctx, `SELECT name, checkpoint < $2, parked>0 FROM urdr_grants
 WHERE shard = $1 AND NOT unstarted AND (checkpoint < $2 OR parked>0 OR name = ANY($3::text[]))`, shard, last, r.GetReactors())
	if err != nil {
		return err
	}
	defer rows.Close()
	var keys []string
	names := map[string]string{}
	for rows.Next() {
		var name string
		var behind, parked bool
		if err := rows.Scan(&name, &behind, &parked); err != nil {
			return err
		}
		unread[name] = behind
		if parked {
			key := cellstate.ParkedKey(name, cellatomic.Ref(r))
			keys, names[key] = append(keys, key), name
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var held map[string]*v.StateEntry
	if len(keys) > 0 {
		if held, err = readState(ctx, tx, int32(shard), keys); err != nil {
			return err
		}
	}
	var unpark []*v.StateChange
	for key := range held {
		unread[names[key]] = true
		unpark = append(unpark, cellstate.Delete(key, cellstate.Any))
	}
	if err := unread.Check(r.GetIgnoredSubscribers()); err != nil {
		return err
	}
	if len(unpark) == 0 {
		return nil
	}
	return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(shard), Changes: unpark}.Build())
}
