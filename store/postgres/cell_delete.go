package postgres

import (
	"context"
	"errors"
	"maps"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

func (c *cell) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := cellatomic.CheckDelete(r); err != nil {
		return nil, err
	}
	ref := cellatomic.Ref(r)
	err := c.db.deleteStream(ctx, ref, c, func(tx pgx.Tx) error {
		t := &emissionTx{emissionStore: c.emission, ctx: ctx, tx: tx, reads: true}
		if err := t.Drained(r); err != nil {
			return err
		}
		return emission.CheckDelete(t, ref)
	})
	if err != nil {
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			return nil, err
		}
		if errors.Is(err, errTablesInUse) {
			return nil, connect.NewError(connect.CodeUnavailable, "stream not deleted: another transaction keeps the tables of urdr locked").WithCause(err)
		}
		return nil, storageError(err)
	}
	c.nextSweep.Store(0)
	return &v.DeleteStreamResponse{}, nil
}

func (c *cell) checkSubscribers(ctx context.Context, tx pgx.Tx, r *v.DeleteStreamRequest, shard int16, last int64) error {
	unread := cellatomic.NewUnread(r)
	rows, err := tx.Query(ctx, `SELECT name, checkpoint < $2, parked>0, pending_effects FROM urdr_grants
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
		var effects cellstate.PendingEffects
		if err := rows.Scan(&name, &behind, &parked, &effects); err != nil {
			return err
		}
		if err := effects.CanDelete(cellatomic.Ref(r)); err != nil {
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
	behind := maps.Clone(unread)
	if err := unread.Check(r.GetIgnoredSubscribers()); err != nil {
		return err
	}
	for name, missed := range behind {
		if missed {
			if err := c.checkUnsent(ctx, tx, name, shard, cellatomic.Ref(r), held[cellstate.ParkedKey(name, cellatomic.Ref(r))]); err != nil {
				return err
			}
		}
	}
	if len(unpark) == 0 {
		return nil
	}
	return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(shard), Changes: unpark}.Build())
}

// deleteSteps considers uncollected effects even for retired reactors.
// Decode their positions in Go so SQL never has to parse scoped tokens.
func (c *cell) deleteSteps(ctx context.Context, tx pgx.Tx, ref store.StreamRef, j int16) error {
	after := ""
	for {
		rows, err := tx.Query(ctx, `SELECT key FROM urdr_cell_state WHERE shard=$1 AND key LIKE 'step/%' AND key>$2 ORDER BY key LIMIT 256`, j, after)
		if err != nil {
			return err
		}
		keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		var names []string
		var seqs []int64
		for _, key := range keys {
			if event, ok := c.db.stepEvent(key); ok && event.shard == j {
				names = append(names, key)
				seqs = append(seqs, int64(event.seq))
			}
		}
		if len(names) > 0 {
			if _, err := tx.Exec(ctx, `DELETE FROM urdr_cell_state s
 USING unnest($4::text[], $5::bigint[]) AS step(key,seq), urdr_events e
 WHERE s.shard=$1 AND s.key=step.key AND e.shard=$1 AND e.stream_type=$2 AND e.stream_id=$3 AND e.seq=step.seq`, j, ref.Type, ref.ID, names, seqs); err != nil {
				return err
			}
		}
		if len(keys) < 256 {
			return nil
		}
		after = keys[len(keys)-1]
	}
}
