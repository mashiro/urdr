package postgres

import (
	"bytes"
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// putRowSQL writes one entry of a stream's row for every index of the list,
// without data for an index that does not have the row now. The stream owns the
// key, so that commands on other streams neither wait nor conflict. A statement
// that looked for the former entries would read index pages that other commands
// write, and make serializable transactions fail for nothing. A row never
// replaces one that was made from a later version of the stream.
const putRowSQL = `INSERT INTO urdr_rows (stream_type, stream_id, list, idx, value, sort, data, version)
 SELECT $1, $2, $3, k.idx, k.value, k.sort, CASE WHEN k.value IS NOT NULL THEN $7::bytea END, $8
 FROM unnest($4::text[], $5::text[], $6::text[]) AS k(idx, value, sort) WHERE ` + appendGate + `
 ON CONFLICT (stream_type, stream_id, list, idx) DO UPDATE SET value = excluded.value, sort = excluded.sort, data = excluded.data, version = excluded.version
 WHERE urdr_rows.version < excluded.version`

// checkReadSQL fails the batch of a command that is not a replay when the rows
// under a value are not the ones that it was decided on (cellatomic.RowsDigest).
// The transaction is serializable, so that it also fails when another command
// changes them at the same time. The errors use a column, because PostgreSQL
// evaluates constants while it plans.
const checkReadSQL = `SELECT CASE WHEN $6::bool AND current_setting('urdr.claim', true) IS DISTINCT FROM 'true' THEN NULL
 WHEN c.outdated THEN ('` + rowsOutdated + ` ' || c.rows)::int
 WHEN c.digest <> $5 THEN ('` + rowsChanged + ` ' || c.rows)::int END
 FROM (SELECT count(*) AS rows, EXISTS(SELECT FROM urdr_row_marks WHERE list=$1) AS outdated,
  sha256(coalesce(string_agg(convert_to(stream_id, 'UTF8') || '\x00'::bytea || sha256(data), ''::bytea ORDER BY stream_id COLLATE "C"), ''::bytea)) AS digest
  FROM (SELECT stream_id, data FROM urdr_rows WHERE list=$1 AND idx=$2 AND value=$3 LIMIT $4) r) c`

const rowsOutdated, rowsChanged = "urdr: outdated rows", "urdr: other rows"

func readReadCheck(br pgx.BatchResults) error {
	_, err := br.Exec()
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch {
		case strings.Contains(pgErr.Message, rowsOutdated):
			return cellatomic.RowsOutdated()
		case strings.Contains(pgErr.Message, rowsChanged):
			return cellatomic.RowsChanged()
		}
	}
	return err
}

// markRowSQL records that a row is outdated.
const markRowSQL = `INSERT INTO urdr_row_marks (list, stream_id) SELECT $1, $2 WHERE ` + appendGate + ` ON CONFLICT DO NOTHING`

// queueRows replaces what the lists have of the command's streams.
func queueRows(batch *pgx.Batch, r *v.CommitAtomicRequest) {
	for _, row := range r.GetRows() {
		d := r.GetDecisions()[row.GetStreamIndex()]
		queueRow(batch, cellatomic.Ref(d), cellatomic.VersionAfter(d), row)
	}
}

func queueRow(batch *pgx.Batch, ref store.StreamRef, version uint64, row *v.RowChange) {
	values, sorts := make([]*string, len(row.GetIndexes())), make([]*string, len(row.GetIndexes()))
	for i, index := range row.GetIndexes() {
		if k := cellatomic.RowKey(row, index); k != nil {
			values[i], sorts[i] = new(k.GetValue()), new(k.GetSort())
		}
	}
	batch.Queue(putRowSQL, ref.Type, ref.ID, row.GetList(), row.GetIndexes(), values, sorts, sqlBytes(row.GetData()), int64(version))
}

// StoreRows locks the streams, so that no command or deletion comes between
// their versions and the rows. It takes them in one order, and asks which are
// deleted once it has them.
func (t *emissionTx) StoreRows(typ string, rows []*v.StreamRow, fill bool) error {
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
		if gone[id] {
			batch.Queue("DELETE FROM urdr_rows WHERE stream_type=$1 AND stream_id=$2 AND list=$3", typ, id, row.GetList())
		} else if now := versions[id]; now == 0 || r.GetVersion() == 0 || r.GetVersion() > now {
			continue
		} else {
			queueRow(batch, store.StreamRef{Type: typ, ID: id}, r.GetVersion(), row)
			if r.GetVersion() < now {
				if fill {
					batch.Queue(markRowSQL, row.GetList(), id)
				}
				continue
			}
		}
		batch.Queue("DELETE FROM urdr_row_marks WHERE list=$1 AND stream_id=$2", row.GetList(), id)
	}
	return t.tx.SendBatch(t.ctx, batch).Close()
}

// Differ reads the streams, their marks and their rows in one statement.
func (t *emissionTx) Differ(typ string, rows []*v.StreamRow) (result emission.Difference, err error) {
	if len(rows) == 0 {
		return result, nil
	}
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.GetStreamId()
	}
	stored, versions, outdated := map[string]*v.RowChange{}, map[string]uint64{}, map[string]bool{}
	found, err := t.tx.Query(t.ctx, `SELECT s.stream_id, s.version,
  EXISTS(SELECT FROM urdr_row_marks m WHERE m.list=$3 AND m.stream_id=s.stream_id), r.idx, r.value, r.sort, r.data FROM urdr_streams s
 LEFT JOIN urdr_rows r ON r.stream_type=s.stream_type AND r.stream_id=s.stream_id AND r.list=$3 AND r.value IS NOT NULL
 WHERE s.stream_type=$1 AND s.stream_id=ANY($2::text[])
 AND NOT EXISTS(SELECT FROM urdr_deleted d WHERE d.shard=s.shard AND d.stream_type=s.stream_type AND d.stream_id=s.stream_id AND d.state<>'closed')`,
		typ, ids, rows[0].GetRow().GetList())
	if err != nil {
		return result, err
	}
	var id string
	var version int64
	var marked bool
	var index, value, sort *string
	var data []byte
	if _, err := pgx.ForEachRow(found, []any{&id, &version, &marked, &index, &value, &sort, &data}, func() error {
		versions[id], outdated[id] = uint64(version), marked
		if stored[id] == nil {
			stored[id] = new(v.RowChange)
		}
		if index != nil {
			row := stored[id]
			row.SetKeys(append(row.GetKeys(), v.RowKey_builder{Index: *index, Value: *value, Sort: *sort}.Build()))
			row.SetData(bytes.Clone(data))
		}
		return nil
	}); err != nil {
		return result, err
	}
	for _, r := range rows {
		switch id := r.GetStreamId(); {
		case stored[id] == nil:
		case versions[id] != r.GetVersion():
			result.Moved = append(result.Moved, id)
		case outdated[id]:
			result.Outdated++
		case !cellatomic.SameRow(stored[id], r.GetRow()):
			result.Different = append(result.Different, id)
		}
	}
	return result, nil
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
	args := []any{nil, r.GetIndex(), r.GetValue(), limit + 1, nil, cellatomic.MaxOutdated + 1, cellatomic.MaxRowBytes, r.GetOutdatedAfter()}
	if r.GetDescending() {
		order = "DESC"
	}
	if r.GetOutdatedAfter() != "" {
		args[3] = 0 // Only the outdated streams are wanted.
	}
	if r.HasAfter() {
		rest = " AND (sort, stream_id) > ($9, $10)"
		if r.GetDescending() {
			rest = " AND (sort, stream_id) < ($9, $10)"
		}
		args = append(args, r.GetAfter().GetSort(), r.GetAfter().GetStreamId())
	}
	query := `WITH e AS (SELECT version FROM urdr_emission WHERE shard=0 AND ` + c.db.inEpoch() + `)
 SELECT * FROM (
 SELECT e.version, 0 AS kind, NULL AS sort, (SELECT max(stream_id) FROM urdr_row_marks WHERE list=$1) AS stream_id, NULL::bytea AS data, 0::int8 AS at FROM e
 UNION ALL SELECT e.version, 1, NULL, m.stream_id, NULL, coalesce(s.version, 0) FROM e
  CROSS JOIN LATERAL (SELECT stream_id FROM urdr_row_marks WHERE list=$1 AND stream_id > $8 ORDER BY stream_id LIMIT $6) m
  LEFT JOIN urdr_streams s ON s.stream_type=$5 AND s.stream_id=m.stream_id
   AND NOT EXISTS(SELECT FROM urdr_deleted d WHERE d.shard=s.shard AND d.stream_type=s.stream_type AND d.stream_id=s.stream_id AND d.state<>'closed')
 UNION ALL SELECT e.version, 2, r.sort, r.stream_id, r.data, 0 FROM e
  CROSS JOIN LATERAL (SELECT sort, stream_id, data,
   sum(octet_length(data)) OVER (ORDER BY sort ` + order + `, stream_id ` + order + ` ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS before
   FROM (SELECT sort, stream_id, data FROM urdr_rows
    WHERE list=$1 AND idx=$2 AND value=$3` + rest + ` ORDER BY sort ` + order + `, stream_id ` + order + ` LIMIT $4) p) r
  WHERE coalesce(r.before, 0) <= $7) q
 ORDER BY kind, CASE WHEN kind=1 THEN stream_id END COLLATE "C", sort COLLATE "C" ` + order + `, stream_id COLLATE "C" ` + order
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
			case 0:
				if id != nil {
					page.Out.SetLastOutdated(*id)
				}
			case 1:
				more = page.AddOutdated(*id, uint64(at)) || r.GetSettled()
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
