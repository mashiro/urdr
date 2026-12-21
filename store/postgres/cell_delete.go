package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

func (c *cell) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := cellatomic.CheckDelete(r, c.accepts); err != nil {
		return nil, err
	}
	err := c.db.deleteStream(ctx, cellatomic.Ref(r), r.GetReactors(), c)
	if errors.Is(err, store.ErrBehind) {
		return nil, cellatomic.Behind()
	}
	if err != nil {
		return nil, storageError(err)
	}
	c.nextSweep.Store(0)
	return &v.DeleteStreamResponse{}, nil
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
			k, err := c.eventKey(cellstate.StepPosition(key))
			if err == nil && k.Shard == j {
				names = append(names, key)
				seqs = append(seqs, int64(k.Seq))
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
