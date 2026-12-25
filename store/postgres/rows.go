package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
)

// putRowSQL writes one entry of a stream's row for every index of the list,
// without data for an index that does not have the row now. The stream owns the
// key, so that commands on other streams neither wait nor conflict. A statement
// that looked for the former entries would read index pages that other commands
// write, and make serializable transactions fail for nothing.
const putRowSQL = `INSERT INTO urdr_rows (stream_type, stream_id, list, idx, value, sort, data)
 SELECT $1, $2, $3, k.idx, k.value, k.sort, CASE WHEN k.value IS NOT NULL THEN $7::bytea END
 FROM unnest($4::text[], $5::text[], $6::text[]) AS k(idx, value, sort) WHERE ` + appendGate + `
 ON CONFLICT (stream_type, stream_id, list, idx) DO UPDATE SET value = excluded.value, sort = excluded.sort, data = excluded.data`

// queueRows replaces what the lists have of the command's streams.
func queueRows(batch *pgx.Batch, r *v.CommitAtomicRequest) {
	for _, row := range r.GetRows() {
		ref := cellatomic.Ref(r.GetDecisions()[row.GetStreamIndex()])
		values, sorts := make([]*string, len(row.GetIndexes())), make([]*string, len(row.GetIndexes()))
		for i, index := range row.GetIndexes() {
			if k := cellatomic.RowKey(row, index); k != nil {
				values[i], sorts[i] = new(k.GetValue()), new(k.GetSort())
			}
		}
		batch.Queue(putRowSQL, ref.Type, ref.ID, row.GetList(), row.GetIndexes(), values, sorts, sqlBytes(row.GetData()))
	}
}

// ListRows reads a page and the version of the contract in one statement.
func (c *cell) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	limit, err := cellatomic.CheckList(r)
	if err != nil {
		return nil, err
	}
	order, rest := "ASC", ""
	args := []any{nil, r.GetIndex(), r.GetValue(), limit + 1}
	if r.GetDescending() {
		order = "DESC"
	}
	if r.HasAfter() {
		rest = " AND (sort, stream_id) > ($5, $6)"
		if r.GetDescending() {
			rest = " AND (sort, stream_id) < ($5, $6)"
		}
		args = append(args, r.GetAfter().GetSort(), r.GetAfter().GetStreamId())
	}
	var page cellatomic.RowPage
	err = c.emission.current(ctx, func(d *emission.Definition) error {
		page = cellatomic.RowPage{Limit: limit}
		list, refusal := d.StoredList(r.GetList(), r.GetVersion())
		args[0] = list
		rows, err := c.db.pool.Query(ctx, `SELECT e.version, r.sort, r.stream_id, r.data FROM urdr_emission e
 LEFT JOIN LATERAL (SELECT sort, stream_id, data FROM urdr_rows
  WHERE list=$1 AND idx=$2 AND value=$3`+rest+` ORDER BY sort `+order+`, stream_id `+order+` LIMIT $4) r ON true
 WHERE e.shard=0 AND `+c.db.inEpoch()+` ORDER BY r.sort `+order+`, r.stream_id `+order, args...)
		if err != nil {
			return storageError(err)
		}
		defer rows.Close()
		var version int64
		found := false
		for rows.Next() {
			var sort, id *string
			var data []byte
			if err := rows.Scan(&version, &sort, &id, &data); err != nil {
				return storageError(err)
			}
			found = true
			if id == nil || !page.Add(*sort, *id, data) {
				break
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return storageError(err)
		}
		if !found {
			return storageError(pgx.ErrNoRows)
		}
		if uint64(version) != d.Version() {
			return errEmissionChanged
		}
		return refusal
	})
	if err != nil {
		return nil, err
	}
	return &page.Out, nil
}
