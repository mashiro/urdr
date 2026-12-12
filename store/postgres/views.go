package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/store"
)

func safeIdent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// maxIdent is how many bytes of a name PostgreSQL keeps.
const maxIdent = 63

// shortIdent returns name as PostgreSQL keeps it whole: a longer name is
// cut and ends in a digest of all of it, so that names PostgreSQL would cut
// to the same bytes (a view's versions, its indexes) stay apart.
func shortIdent(name string) string {
	if len(name) <= maxIdent {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	digest := hex.EncodeToString(sum[:6])
	return name[:maxIdent-len(digest)-1] + "_" + digest
}

func viewTableName(view string, version int64) string {
	return shortIdent(fmt.Sprintf("urdr_view_%s_v%d", safeIdent(view), version))
}

func indexColName(name string) string {
	return shortIdent("idx_" + safeIdent(name))
}

// viewIndexName names the index of a view's table on an index column.
func viewIndexName(tbl, col string) string {
	return shortIdent(tbl + "_" + col)
}

func indexSQLType(kind store.IndexKind) string {
	switch kind {
	case store.IndexString:
		return "TEXT NOT NULL DEFAULT ''"
	case store.IndexInt64:
		return "INT8 NOT NULL DEFAULT 0"
	case store.IndexBool:
		return "BOOL NOT NULL DEFAULT false"
	case store.IndexTime:
		return "TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01T00:00:00Z'"
	}
	panic(fmt.Sprintf("postgres: unknown IndexKind %d", kind))
}

func defaultIndexVal(kind store.IndexKind) any {
	switch kind {
	case store.IndexString:
		return ""
	case store.IndexInt64:
		return int64(0)
	case store.IndexBool:
		return false
	case store.IndexTime:
		return time.Unix(0, 0).UTC()
	}
	return nil
}

// EnsureViews creates the tables and indexes of the specs that lack one,
// and returns the active versions of their views. One read finds what is
// there: specs that lack nothing cost no other call and take no lock, where
// CREATE INDEX IF NOT EXISTS would lock the table of an index that exists
// against the view's writers. What is missing is created in one query.
func (s *Store) EnsureViews(ctx context.Context, specs []store.ViewSpec) (map[string]int64, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	names := make([]string, len(specs))
	var relations []string
	for i, spec := range specs {
		names[i] = spec.Name
		relations = append(relations, viewRelations(spec)...)
	}
	active, there, err := s.viewsThere(ctx, names, relations)
	if err != nil {
		return nil, err
	}
	var ddl []string
	var lacking, unrecorded []store.ViewSpec
	for _, spec := range specs {
		_, recorded := active[spec.Name]
		if recorded && !slices.ContainsFunc(viewRelations(spec), func(r string) bool { return !there[r] }) {
			continue
		}
		statements, apart := viewDDL(spec)
		ddl = append(ddl, statements...)
		lacking = append(lacking, spec)
		unrecorded = append(unrecorded, apart...)
	}
	if len(ddl) == 0 {
		return active, nil
	}
	if err := s.execDDL(ctx, ddl...); err != nil {
		// Each apart, to tell which view's statements fail.
		for _, spec := range lacking {
			statements, _ := viewDDL(spec)
			if err := s.execDDL(ctx, statements...); err != nil {
				return nil, fmt.Errorf("postgres: ensure view %s v%d: %w", spec.Name, spec.Version, err)
			}
		}
	}
	if err := s.recordViews(ctx, unrecorded); err != nil {
		return nil, err
	}
	active, _, err = s.viewsThere(ctx, names, nil)
	return active, err
}

// viewRelations returns the names PostgreSQL gives spec's table and
// indexes: unquoted in the statements that create them, so in lower case.
func viewRelations(spec store.ViewSpec) []string {
	tbl := strings.ToLower(viewTableName(spec.Name, spec.Version))
	relations := []string{tbl}
	for _, idx := range spec.Indexes {
		relations = append(relations, strings.ToLower(viewIndexName(viewTableName(spec.Name, spec.Version), indexColName(idx.Name))))
	}
	return relations
}

// viewsThere reads the active versions of the views named and which of the
// relations exist, in one query.
func (s *Store) viewsThere(ctx context.Context, names, relations []string) (active map[string]int64, there map[string]bool, err error) {
	rows, _ := s.pool.Query(ctx, `
		SELECT true, name, active_version FROM urdr_views WHERE name = ANY($1)
		UNION ALL
		SELECT false, r, 0 FROM unnest($2::TEXT[]) AS r WHERE to_regclass(quote_ident(r)) IS NOT NULL`,
		once, names, relations)
	active, there = make(map[string]int64, len(names)), make(map[string]bool, len(relations))
	var view bool
	var name string
	var version int64
	_, err = pgx.ForEachRow(rows, []any{&view, &name, &version}, func() error {
		if view {
			active[name] = version
		} else {
			there[name] = true
		}
		return nil
	})
	return active, there, err
}

// viewDDL returns the statements that create spec's table and indexes and
// record its version when the view has none. A view whose name cannot be
// quoted in a statement is returned to be recorded apart.
func viewDDL(spec store.ViewSpec) (ddl []string, unrecorded []store.ViewSpec) {
	tbl := viewTableName(spec.Name, spec.Version)
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", tbl)
	b.WriteString("\tkey TEXT PRIMARY KEY,\n")
	b.WriteString("\tdata BYTEA NOT NULL")
	for _, idx := range spec.Indexes {
		fmt.Fprintf(&b, ",\n\t%s %s", indexColName(idx.Name), indexSQLType(idx.Kind))
	}
	b.WriteString("\n)")
	ddl = []string{b.String()}
	for _, idx := range spec.Indexes {
		col := indexColName(idx.Name)
		ddl = append(ddl, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s, key)", viewIndexName(tbl, col), tbl, col))
	}
	// The view's version travels with them when its name can be quoted
	// whatever the server's settings for strings: between dollar signs,
	// when it has none.
	const quote = "$v$"
	if strings.Contains(spec.Name, "$") {
		return ddl, []store.ViewSpec{spec}
	}
	return append(ddl, fmt.Sprintf(`INSERT INTO urdr_views (name, active_version, updated_at)
		VALUES (%s%s%s, %d, now()) ON CONFLICT (name) DO NOTHING`, quote, spec.Name, quote, spec.Version)), nil
}

// recordViews records the versions of views that have none.
func (s *Store) recordViews(ctx context.Context, specs []store.ViewSpec) error {
	for _, spec := range specs {
		if _, err := s.pool.Exec(ctx, `
			INSERT INTO urdr_views (name, active_version, updated_at)
			VALUES ($1, $2, now())
			ON CONFLICT (name) DO NOTHING`,
			spec.Name, spec.Version,
		); err != nil {
			return err
		}
	}
	return nil
}

// ActiveViewVersion returns the active version serving queries for view.
func (s *Store) ActiveViewVersion(ctx context.Context, view string) (int64, bool, error) {
	var ver int64
	err := s.pool.QueryRow(ctx, `SELECT active_version FROM urdr_views WHERE name = $1`, view).Scan(&ver)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return ver, true, nil
}

// ActivateView sets urdr_views.active_version to version unless a newer
// version is active already.
func (s *Store) ActivateView(ctx context.Context, view string, version int64) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO urdr_views (name, active_version, updated_at)
			VALUES ($1, $2, now()) ON CONFLICT (name) DO UPDATE SET active_version = EXCLUDED.active_version, updated_at = EXCLUDED.updated_at
			WHERE urdr_views.active_version < EXCLUDED.active_version`,
			view, version,
		)
		return err
	})
}

func (s *Store) resolveViewVersion(ctx context.Context, view string, version int64) (int64, error) {
	if version > 0 {
		return version, nil
	}
	v, ok, err := s.ActiveViewVersion(ctx, view)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 1, nil
	}
	return v, nil
}

// GetView reads one row by key from view (active version when version == 0).
func (s *Store) GetView(ctx context.Context, view string, version int64, key string) ([]byte, bool, error) {
	if version > 0 {
		return s.getRow(ctx, view, version, key)
	}
	if last, ok := s.viewHints.Load(view); ok {
		hint := last.(int64)
		active, data, found, err := s.getActiveRow(ctx, view, hint, key)
		if err == nil {
			if active == hint {
				return data, found, nil
			}
			s.viewHints.Store(view, active)
			return s.getRow(ctx, view, active, key)
		}
		// A previous version's table may have been removed after activation.
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42P01" {
			return nil, false, err
		}
	}
	active, err := s.resolveViewVersion(ctx, view, 0)
	if err != nil {
		return nil, false, err
	}
	data, found, err := s.getRow(ctx, view, active, key)
	if err == nil {
		s.viewHints.Store(view, active)
	}
	return data, found, err
}

// getActiveRow checks the active version and reads the hinted table in one
// snapshot. A blue-green switch costs one more read of the new table.
func (s *Store) getActiveRow(ctx context.Context, view string, hint int64, key string) (int64, []byte, bool, error) {
	q := fmt.Sprintf(`SELECT v.active_version, t.key IS NOT NULL, t.data
FROM (
    SELECT COALESCE((SELECT active_version FROM urdr_views WHERE name=$1), 1) AS active_version
) v
LEFT JOIN %s t ON v.active_version=$2 AND t.key=$3`, viewTableName(view, hint))
	var active int64
	var found bool
	var data []byte
	err := s.pool.QueryRow(ctx, q, view, hint, key).Scan(&active, &found, &data)
	return active, data, found, err
}

func (s *Store) getRow(ctx context.Context, view string, version int64, key string) ([]byte, bool, error) {
	tbl := viewTableName(view, version)
	var data []byte
	err := s.pool.QueryRow(ctx, fmt.Sprintf(`SELECT data FROM %s WHERE key = $1`, tbl), key).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// GetViews reads a batch of keys from one resolved view version.
func (s *Store) GetViews(ctx context.Context, view string, version int64, keys []string) (map[string][]byte, error) {
	if len(keys) == 0 {
		return map[string][]byte{}, nil
	}
	ver, err := s.resolveViewVersion(ctx, view, version)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`SELECT key, data FROM %s WHERE key = ANY($1)`, viewTableName(view, ver)), keys)
	if err != nil {
		return nil, err
	}
	return readViewRows(rows)
}

// GetViewsTx prefetches multiple rows by key inside tx for batched ViewTx updates.
func (s *Store) GetViewsTx(ctx context.Context, tx store.Tx, view string, version int64, keys []string) (map[string][]byte, error) {
	if len(keys) == 0 {
		return map[string][]byte{}, nil
	}
	var ptx pgx.Tx
	if kept, ok := tx.(*inlineTx); ok {
		// Not through Tx: the writes that follow the read are kept too.
		if err := kept.flush(ctx); err != nil {
			return nil, err
		}
		ptx = kept.tx
	} else if ptx = Tx(tx); ptx == nil {
		return nil, errors.New("postgres: GetViewsTx requires a postgres transaction")
	}
	tbl := viewTableName(view, version)
	rows, err := ptx.Query(ctx, fmt.Sprintf(`SELECT key, data FROM %s WHERE key = ANY($1)`, tbl), keys)
	if err != nil {
		return nil, err
	}
	return readViewRows(rows)
}

func readViewRows(rows pgx.Rows) (map[string][]byte, error) {
	defer rows.Close()
	out := make(map[string][]byte)
	for rows.Next() {
		var k string
		var data []byte
		if err := rows.Scan(&k, &data); err != nil {
			return nil, err
		}
		out[k] = data
	}
	return out, rows.Err()
}

// ApplyViewsTx writes batched upserts and deletes inside tx.
func (s *Store) ApplyViewsTx(ctx context.Context, tx store.Tx, mutations []store.ViewMutation) error {
	if len(mutations) == 0 {
		return nil
	}
	if kept, ok := tx.(*inlineTx); ok && !kept.direct && kept.failed == nil {
		queueViews(&kept.batch, mutations, "")
		return nil
	}
	ptx := Tx(tx)
	if ptx == nil {
		return errors.New("postgres: ApplyViewsTx requires a postgres transaction")
	}
	var batch pgx.Batch
	queueViews(&batch, mutations, "")
	if batch.Len() == 0 {
		return nil
	}
	br := ptx.SendBatch(ctx, &batch)
	for range batch.Len() {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return err
		}
	}
	return br.Close()
}

// queueViews adds materialized view writes to an existing transaction batch.
// A gate is an SQL condition every write depends on; the batch of a single
// stream's append passes appendGate. Without one the writes are unconditional.
func queueViews(batch *pgx.Batch, mutations []store.ViewMutation, gate string) {
	for _, m := range mutations {
		tbl := viewTableName(m.View, m.Version)
		if len(m.Deletes) > 0 {
			q := fmt.Sprintf(`DELETE FROM %s WHERE key = ANY($1)`, tbl)
			if gate != "" {
				q += " AND " + gate
			}
			batch.Queue(q, m.Deletes)
		}
		if len(m.Upserts) > 0 {
			cols := make([]string, 0, 2+len(m.Indexes))
			types := make([]string, 0, 2+len(m.Indexes))
			cols = append(cols, "key", "data")
			types = append(types, "TEXT", "BYTEA")
			for _, idx := range m.Indexes {
				cols = append(cols, indexColName(idx.Name))
				types = append(types, strings.Fields(indexSQLType(idx.Kind))[0])
			}
			var q strings.Builder
			fmt.Fprintf(&q, "INSERT INTO %s (%s) ", tbl, strings.Join(cols, ", "))
			if gate != "" {
				// A filtered row source needs its types named: the first
				// row's casts give them to every row.
				q.WriteString("SELECT * FROM (")
			}
			q.WriteString("VALUES ")
			args := make([]any, 0, len(m.Upserts)*len(cols))
			param := 1
			for i, row := range m.Upserts {
				if i > 0 {
					q.WriteString(", ")
				}
				q.WriteByte('(')
				for c := range cols {
					if c > 0 {
						q.WriteString(", ")
					}
					fmt.Fprintf(&q, "$%d", param)
					if gate != "" && i == 0 {
						q.WriteString("::" + types[c])
					}
					param++
				}
				q.WriteByte(')')
				args = append(args, row.Key, row.Data)
				for _, idx := range m.Indexes {
					v, ok := row.Indexes[idx.Name]
					if !ok || v == nil {
						v = defaultIndexVal(idx.Kind)
					}
					args = append(args, v)
				}
			}
			if gate != "" {
				q.WriteString(") AS v WHERE " + gate)
			}
			q.WriteString(viewConflict(cols))
			batch.Queue(q.String(), args...)
		}
	}
}

// ListView reads rows matching q in deterministic order with keyset pagination.
func (s *Store) ListView(ctx context.Context, q store.ViewQuery) ([]store.ViewRow, error) {
	ver, err := s.resolveViewVersion(ctx, q.View, q.Version)
	if err != nil {
		return nil, err
	}
	tbl := viewTableName(q.View, ver)
	var b strings.Builder
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	var col string
	if q.Index != "" {
		col = indexColName(q.Index)
		fmt.Fprintf(&b, "SELECT key, data, %s FROM %s", col, tbl)
	} else {
		fmt.Fprintf(&b, "SELECT key, data FROM %s", tbl)
	}

	var conds []string
	targetCol := "key"
	if col != "" {
		targetCol = col
	}
	addBound := func(op store.ViewRangeOp, val any) {
		switch op {
		case store.OpNone:
		case store.OpEq:
			conds = append(conds, fmt.Sprintf("%s = %s", targetCol, addArg(val)))
		case store.OpGt:
			conds = append(conds, fmt.Sprintf("%s > %s", targetCol, addArg(val)))
		case store.OpGte:
			conds = append(conds, fmt.Sprintf("%s >= %s", targetCol, addArg(val)))
		case store.OpLt:
			conds = append(conds, fmt.Sprintf("%s < %s", targetCol, addArg(val)))
		case store.OpLte:
			conds = append(conds, fmt.Sprintf("%s <= %s", targetCol, addArg(val)))
		}
	}
	addBound(q.MinOp, q.MinVal)
	addBound(q.MaxOp, q.MaxVal)

	if q.HasAfter {
		cmp := ">"
		if q.Desc {
			cmp = "<"
		}
		if col != "" {
			conds = append(conds, fmt.Sprintf("(%s, key) %s (%s, %s)", col, cmp, addArg(q.AfterVal), addArg(q.AfterKey)))
		} else {
			conds = append(conds, fmt.Sprintf("key %s %s", cmp, addArg(q.AfterKey)))
		}
	}

	if len(conds) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(conds, " AND "))
	}

	dir := "ASC"
	if q.Desc {
		dir = "DESC"
	}
	if col != "" {
		fmt.Fprintf(&b, " ORDER BY %s %s, key %s", col, dir, dir)
	} else {
		fmt.Fprintf(&b, " ORDER BY key %s", dir)
	}
	if q.Limit > 0 {
		fmt.Fprintf(&b, " LIMIT %s", addArg(q.Limit))
	}

	rows, err := s.pool.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.ViewRow
	for rows.Next() {
		var row store.ViewRow
		if col != "" {
			var idxVal any
			switch q.IndexKind {
			case store.IndexString:
				var v string
				err = rows.Scan(&row.Key, &row.Data, &v)
				idxVal = v
			case store.IndexInt64:
				var v int64
				err = rows.Scan(&row.Key, &row.Data, &v)
				idxVal = v
			case store.IndexBool:
				var v bool
				err = rows.Scan(&row.Key, &row.Data, &v)
				idxVal = v
			case store.IndexTime:
				var v time.Time
				err = rows.Scan(&row.Key, &row.Data, &v)
				idxVal = v
			}
			if err != nil {
				return nil, err
			}
			row.Indexes = map[string]any{q.Index: idxVal}
		} else {
			if err := rows.Scan(&row.Key, &row.Data); err != nil {
				return nil, err
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// ResetView empties the versioned view table inside tx.
func (s *Store) ResetView(ctx context.Context, tx store.Tx, view string, version int64) error {
	tbl := viewTableName(view, version)
	return tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s`, tbl))
}

// appendViewCTEs combines independent single-row upserts or deletes with the
// append's ins CTE. PostgreSQL rejects multiple mutations of the same table in
// one statement; overlapping and bulk mutations retain the ordered batch path.
func appendViewCTEs(mutations []store.ViewMutation, offset int) (string, []any, bool) {
	seen := make(map[string]bool, len(mutations))
	var q strings.Builder
	var args []any
	param := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", offset+len(args))
	}
	for i, m := range mutations {
		if len(m.Upserts) == 0 && len(m.Deletes) == 0 {
			continue
		}
		tbl := viewTableName(m.View, m.Version)
		if seen[tbl] || len(m.Upserts) > 1 || (len(m.Upserts) > 0 && len(m.Deletes) > 0) {
			return "", nil, false
		}
		seen[tbl] = true
		fmt.Fprintf(&q, ", view_%d AS (", i)
		if len(m.Deletes) > 0 {
			fmt.Fprintf(&q, "DELETE FROM %s WHERE key = ANY(%s) AND EXISTS (SELECT 1 FROM ins) RETURNING key)", tbl, param(m.Deletes))
			continue
		}
		row := m.Upserts[0]
		cols := []string{"key", "data"}
		values := []string{param(row.Key), param(row.Data)}
		for _, idx := range m.Indexes {
			cols = append(cols, indexColName(idx.Name))
			v := row.Indexes[idx.Name]
			if v == nil {
				v = defaultIndexVal(idx.Kind)
			}
			values = append(values, param(v))
		}
		fmt.Fprintf(&q, "INSERT INTO %s (%s) SELECT %s WHERE EXISTS (SELECT 1 FROM ins) %s RETURNING key)",
			tbl, strings.Join(cols, ", "), strings.Join(values, ", "), viewConflict(cols))
	}
	return q.String(), args, true
}

// viewConflict updates the entire materialized row, including typed indexes.
func viewConflict(cols []string) string {
	updates := make([]string, 0, len(cols)-1)
	for _, col := range cols[1:] {
		updates = append(updates, col+" = EXCLUDED."+col)
	}
	return " ON CONFLICT (key) DO UPDATE SET " + strings.Join(updates, ", ")
}
