package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// An absent generation is zero. A deleted stream can never be reused.
const staleClaim = `EXISTS (SELECT 1 FROM urdr_unique_generation g
    WHERE g.stream_type=u.stream_type AND g.stream_id=u.stream_id
    AND (g.namespace='' OR (g.namespace=u.namespace AND g.generation>u.generation)))`

// queueUniques preserves event order within the guarded serializable batch.
// A live foreign claim survives the DELETE and the primary key rejects the INSERT.
func queueUniques(batch *pgx.Batch, uniques []store.UniqueOp) {
	const release = `DELETE FROM urdr_unique u WHERE namespace=$1 AND value=$2 AND ` + appendGate + `
        AND ((stream_type=$3 AND stream_id=$4) OR ($5::bool AND ` + staleClaim + `))`
	for _, u := range uniques {
		if u.ReleaseAll {
			batch.Queue(`INSERT INTO urdr_unique_generation AS g
                SELECT $1::text,$2::text,$3::text,1,true WHERE `+appendGate+`
                ON CONFLICT (stream_type,stream_id,namespace)
                DO UPDATE SET generation=g.generation+1,pending=true`,
				u.Stream.Type, u.Stream.ID, u.Namespace)
		}
		for _, value := range u.Release {
			batch.Queue(release, u.Namespace, value, u.Stream.Type, u.Stream.ID, false)
		}
		for _, value := range u.Claim {
			batch.Queue(release, u.Namespace, value, u.Stream.Type, u.Stream.ID, true)
			batch.Queue(`INSERT INTO urdr_unique (namespace,value,stream_type,stream_id,generation)
                SELECT $1::text,$2::text,$3::text,$4::text,COALESCE(
                    (SELECT generation FROM urdr_unique_generation
                    WHERE stream_type=$3 AND stream_id=$4 AND namespace=$1),0)
                WHERE `+appendGate, u.Namespace, value, u.Stream.Type, u.Stream.ID)
		}
	}
}

// SweepUnique locks one pending marker. Deleted rows are the durable cursor:
// retries start at the first remaining stale row in the owner index.
func (c *cell) SweepUnique(ctx context.Context, r *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error) {
	// Local releases wake the worker immediately. Periodically check for
	// work from other processes without reserving a pool connection.
	if r.GetPoll() {
		now := time.Now()
		prior := c.nextSweep.Load()
		// Reserve the idle interval before reading. A concurrent release
		// that clears the deadline must not be hidden by an empty result.
		if now.UnixNano() < prior || !c.nextSweep.CompareAndSwap(prior, now.Add(30*time.Second).UnixNano()) {
			return &v.SweepUniqueResponse{}, nil
		}
	}
	var progress bool
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		var typ, id, ns string
		var generation int64
		err := tx.QueryRow(ctx, `SELECT stream_type,stream_id,namespace,generation
            FROM urdr_unique_generation WHERE pending LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&typ, &id, &ns, &generation)
		progress = err == nil
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		sql := `DELETE FROM urdr_unique WHERE ctid IN (
            SELECT ctid FROM urdr_unique WHERE stream_type=$1 AND stream_id=$2`
		args := []any{typ, id, cellatomic.SweepSize}
		if ns != "" {
			sql += " AND namespace=$4 AND generation<$5"
			args = append(args, ns, generation)
		}
		tag, err := tx.Exec(ctx, sql+" LIMIT $3 FOR UPDATE)", args...)
		if err != nil || tag.RowsAffected() == cellatomic.SweepSize {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE urdr_unique_generation SET pending=false
            WHERE stream_type=$1 AND stream_id=$2 AND namespace=$3`, typ, id, ns)
		return err
	})
	if r.GetPoll() && (err != nil || progress) {
		c.nextSweep.Store(0)
	}
	if err != nil {
		return nil, storageError(err)
	}
	return v.SweepUniqueResponse_builder{Progress: progress}.Build(), nil
}
