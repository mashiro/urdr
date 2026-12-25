package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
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

// markRowSQL records that a row is outdated.
const markRowSQL = `INSERT INTO urdr_row_marks (list, stream_id) SELECT $1, $2 WHERE ` + appendGate + ` ON CONFLICT DO NOTHING`

// queueRows replaces what the lists have of the command's streams.
func queueRows(batch *pgx.Batch, r *v.CommitAtomicRequest) {
	for _, row := range r.GetRows() {
		queueRow(batch, cellatomic.Ref(r.GetDecisions()[row.GetStreamIndex()]), row)
	}
}

func queueRow(batch *pgx.Batch, ref store.StreamRef, row *v.RowChange) {
	values, sorts := make([]*string, len(row.GetIndexes())), make([]*string, len(row.GetIndexes()))
	for i, index := range row.GetIndexes() {
		if k := cellatomic.RowKey(row, index); k != nil {
			values[i], sorts[i] = new(k.GetValue()), new(k.GetSort())
		}
	}
	batch.Queue(putRowSQL, ref.Type, ref.ID, row.GetList(), row.GetIndexes(), values, sorts, sqlBytes(row.GetData()))
}

// StoreRows locks the streams, so that no command or deletion comes between
// their versions and the rows. It takes them in one order, and asks which are
// deleted once it has them.
func (t *emissionTx) StoreRows(typ string, rows []*v.StreamRow, mark bool) error {
	if len(rows) == 0 {
		return nil
	}
	ids, shards := make([]string, len(rows)), make([]int16, len(rows))
	for i, r := range rows {
		ids[i], shards[i] = r.GetStreamId(), t.c.db.shard(store.StreamRef{Type: typ, ID: r.GetStreamId()})
	}
	versions, gone := map[string]uint64{}, map[string]bool{}
	reads := new(pgx.Batch)
	reads.Queue(`SELECT stream_id, version FROM urdr_streams WHERE stream_type=$1 AND stream_id=ANY($2::text[]) ORDER BY stream_id FOR UPDATE`, typ, ids).Query(func(rows pgx.Rows) error {
		var id string
		var version int64
		_, err := pgx.ForEachRow(rows, []any{&id, &version}, func() error { versions[id] = uint64(version); return nil })
		return err
	})
	reads.Queue(`SELECT stream_id FROM urdr_deleted WHERE stream_type=$1 AND state<>'closed'
 AND (shard, stream_id) IN (SELECT * FROM unnest($2::int2[], $3::text[]))`, typ, shards, ids).Query(func(rows pgx.Rows) error {
		var id string
		_, err := pgx.ForEachRow(rows, []any{&id}, func() error { gone[id] = true; return nil })
		return err
	})
	if err := t.tx.SendBatch(t.ctx, reads).Close(); err != nil {
		return err
	}
	batch := new(pgx.Batch)
	batch.Queue("SELECT set_config('urdr.append','true',true)")
	for _, r := range rows {
		id, row := r.GetStreamId(), r.GetRow()
		current := !gone[id] && versions[id] > 0 && versions[id] == r.GetVersion()
		switch {
		case current && len(row.GetKeys()) > 0:
			queueRow(batch, store.StreamRef{Type: typ, ID: id}, row)
		case current || gone[id]:
			batch.Queue("DELETE FROM urdr_rows WHERE stream_type=$1 AND stream_id=$2 AND list=$3", typ, id, row.GetList())
		case mark && versions[id] > 0:
			batch.Queue(markRowSQL, row.GetList(), id)
			continue
		default:
			continue
		}
		batch.Queue("DELETE FROM urdr_row_marks WHERE list=$1 AND stream_id=$2", row.GetList(), id)
	}
	return t.tx.SendBatch(t.ctx, batch).Close()
}

// dropPage limits what one transaction removes of a list.
const dropPage = 1024

func (e *emissionStore) DropRows(ctx context.Context, list string) (more bool, err error) {
	err = e.update(ctx, func(tx pgx.Tx) error {
		more = false
		for _, table := range []string{"urdr_rows", "urdr_row_marks"} {
			tag, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE ctid = ANY(ARRAY(
 SELECT ctid FROM `+table+` WHERE list=$1 LIMIT $2 FOR UPDATE))`, list, dropPage)
			if err != nil {
				return err
			}
			more = more || tag.RowsAffected() == dropPage
		}
		return nil
	})
	return more && err == nil, err
}

// ListRows reads a page, the outdated rows and the version of the contract in
// one statement, and so at one moment. Rows that are too large for the page stay
// in the database, except the first one, which tells that there are more.
func (c *cell) ListRows(ctx context.Context, r *v.ListRowsRequest) (*v.ListRowsResponse, error) {
	limit, err := cellatomic.CheckList(r)
	if err != nil {
		return nil, err
	}
	order, rest := "ASC", ""
	args := []any{nil, r.GetIndex(), r.GetValue(), limit + 1, nil, cellatomic.MaxOutdated + 1, cellatomic.MaxRowBytes}
	if r.GetDescending() {
		order = "DESC"
	}
	if r.HasAfter() {
		rest = " AND (sort, stream_id) > ($8, $9)"
		if r.GetDescending() {
			rest = " AND (sort, stream_id) < ($8, $9)"
		}
		args = append(args, r.GetAfter().GetSort(), r.GetAfter().GetStreamId())
	}
	query := `WITH e AS (SELECT version FROM urdr_emission WHERE shard=0 AND ` + c.db.inEpoch() + `)
 SELECT * FROM (
 SELECT e.version, 0 AS kind, NULL AS sort, NULL AS stream_id, NULL::bytea AS data, 0::int8 AS at FROM e
 UNION ALL SELECT e.version, 1, NULL, m.stream_id, NULL, coalesce(s.version, 0) FROM e
  CROSS JOIN LATERAL (SELECT stream_id FROM urdr_row_marks WHERE list=$1 ORDER BY stream_id LIMIT $6) m
  LEFT JOIN urdr_streams s ON s.stream_type=$5 AND s.stream_id=m.stream_id
   AND NOT EXISTS(SELECT FROM urdr_deleted d WHERE d.shard=s.shard AND d.stream_type=s.stream_type AND d.stream_id=s.stream_id AND d.state<>'closed')
 UNION ALL SELECT e.version, 2, r.sort, r.stream_id, r.data, 0 FROM e
  CROSS JOIN LATERAL (SELECT sort, stream_id, data,
   sum(octet_length(data)) OVER (ORDER BY sort ` + order + `, stream_id ` + order + ` ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS before
   FROM (SELECT sort, stream_id, data FROM urdr_rows
    WHERE list=$1 AND idx=$2 AND value=$3` + rest + ` ORDER BY sort ` + order + `, stream_id ` + order + ` LIMIT $4) p) r
  WHERE coalesce(r.before, 0) <= $7) q
 ORDER BY kind, sort COLLATE "C" ` + order + `, stream_id COLLATE "C" ` + order
	var page cellatomic.RowPage
	err = c.emission.current(ctx, func(d *emission.Definition) error {
		page = cellatomic.RowPage{Limit: limit}
		typ, list, refusal := d.List(r.GetList(), r.GetVersion())
		args[0], args[4] = list, typ
		rows, err := c.db.pool.Query(ctx, query, args...)
		if err != nil {
			return storageError(err)
		}
		defer rows.Close()
		var version, at int64
		var kind int
		found := false
		for more := true; more && rows.Next(); {
			var sort, id *string
			var data []byte
			if err := rows.Scan(&version, &kind, &sort, &id, &data, &at); err != nil {
				return storageError(err)
			}
			found = true
			switch kind {
			case 1:
				more = page.AddOutdated(*id, uint64(at))
			case 2:
				more = page.Add(*sort, *id, data)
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
