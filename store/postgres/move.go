package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// Move names an expected owner and a fresh destination for one stream ID.
type Move struct{ Key, From, To string }

// Move runs or resumes a handoff. Retry the same move after interruption.
func (p *Partitions) Move(ctx context.Context, m Move) error {
	for {
		done, err := p.Advance(ctx, m)
		if err != nil || done {
			return err
		}
	}
}

// Advance commits one durable phase. A true result means the target is live.
// The directory row serializes operators for this key only. Each external
// commit has a local marker so a lost reply cannot undo or repeat a cutover.
func (p *Partitions) Advance(ctx context.Context, m Move) (bool, error) {
	src, dst := p.cells[m.From], p.cells[m.To]
	if m.Key == "" || src == nil || dst == nil || src == dst {
		return false, errors.New("postgres: invalid partition move")
	}
	done := false
	err := pgx.BeginFunc(ctx, p.dir.pool, func(tx pgx.Tx) error {
		var owner, previous, target, phase string
		err := tx.QueryRow(ctx, `SELECT cell,previous_cell,target,phase FROM urdr_routes
   WHERE domain=$1 AND partition_key=$2 FOR UPDATE`, p.domain, m.Key).Scan(&owner, &previous, &target, &phase)
		if err != nil {
			return err
		}
		if phase == "" && owner == m.To && previous == m.From {
			done = true
			return nil
		}
		if phase != "" && (previous != m.From || target != m.To) {
			return ErrMoving
		}
		if (phase != "activating" && owner != m.From) || (phase == "activating" && owner != m.To) {
			return fmt.Errorf("postgres: unexpected owner %q", owner)
		}
		switch phase {
		case "":
			var used bool
			if err := dst.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2)`, p.typ, m.Key).Scan(&used); err != nil {
				return err
			}
			if used {
				return errors.New("postgres: destination has already hosted this partition")
			}
			if _, err := src.pool.Exec(ctx, `INSERT INTO urdr_partitions(stream_type,stream_id,state) VALUES($1,$2,'active') ON CONFLICT DO NOTHING`, p.typ, m.Key); err != nil {
				return err
			}
			previous, target, phase = m.From, m.To, "copying"
		case "copying":
			if err := p.transfer(ctx, m, src, dst); err != nil {
				return err
			}
			phase = "copied"
		case "copied":
			owner, phase = m.To, "activating"
		case "activating":
			tag, err := dst.pool.Exec(ctx, `UPDATE urdr_partitions SET state='active' WHERE stream_type=$1 AND stream_id=$2 AND state IN ('staged','active') AND peer=$3`, p.typ, m.Key, m.From)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errors.New("postgres: missing staged partition")
			}
			done = true
			target, phase = "", ""
		default:
			return fmt.Errorf("postgres: unknown move phase %q", phase)
		}
		_, err = tx.Exec(ctx, `UPDATE urdr_routes SET cell=$3,previous_cell=$4,target=$5,phase=$6,
 visited=CASE WHEN cell<>$3 THEN array_append(visited,cell) ELSE visited END
   WHERE domain=$1 AND partition_key=$2`, p.domain, m.Key, owner, previous, target, phase)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("move %s/%s from %s to %s: %w", p.domain, m.Key, m.From, m.To, err)
	}
	return done, nil
}

// transfer holds the old guard exclusively while copying. READ COMMITTED
// gives the copy a fresh snapshot after earlier writers release their locks.
// Commit the fence first. If staging fails after that, resume from the frozen
// source. A staged guard is never visible as active during the transfer.
func (p *Partitions) transfer(ctx context.Context, m Move, src, dst *Store) error {
	from, err := src.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = from.Rollback(context.Background()) }()
	ref := store.StreamRef{Type: p.typ, ID: m.Key}
	shard := store.Shard(ref, src.shards)
	if err := retire(ctx, from, ref, shard, m.To); err != nil {
		return err
	}
	origin, err := src.Source(ctx)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, dst.pool, func(to pgx.Tx) error {
		if err := stagePartition(ctx, to, ref, m.From, func() error {
			return copyStream(ctx, from, to, ref, shard, streamCopy{origin: origin})
		}); err != nil {
			return err
		}
		return from.Commit(ctx)
	})
}

func retire(ctx context.Context, from pgx.Tx, ref store.StreamRef, shard int16, peer string) error {
	if err := retireGuard(ctx, from, ref, peer); err != nil {
		return err
	}
	return checkProgress(ctx, from, ref, shard)
}
func retireGuard(ctx context.Context, from pgx.Tx, ref store.StreamRef, peer string) error {
	tag, err := from.Exec(ctx, `UPDATE urdr_partitions SET state='retired',peer=$3
 WHERE stream_type=$1 AND stream_id=$2 AND (state='active' OR (state='retired' AND peer=$3))`, ref.Type, ref.ID, peer)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("postgres: source does not own partition")
	}
	return nil
}
func checkProgress(ctx context.Context, from pgx.Tx, ref store.StreamRef, shard int16) error {
	var behind bool
	if err := from.QueryRow(ctx, `WITH last AS (SELECT max(seq) AS seq FROM urdr_events WHERE shard=$1 AND stream_type=$2 AND stream_id=$3)
 SELECT EXISTS(SELECT FROM (SELECT name FROM urdr_registry WHERE kind='reactor'
 UNION SELECT name FROM urdr_followers WHERE shard=$1) r CROSS JOIN last
 LEFT JOIN urdr_followers f ON f.name=r.name AND f.shard=$1 WHERE COALESCE(f.seq,0)<last.seq)
 OR EXISTS(SELECT FROM urdr_events e JOIN urdr_skipped s USING(shard,seq) WHERE e.shard=$1 AND e.stream_type=$2 AND e.stream_id=$3)`, shard, ref.Type, ref.ID).Scan(&behind); err != nil {
		return err
	}
	if behind {
		return store.ErrBehind
	}
	return nil
}

func stagePartition(ctx context.Context, to pgx.Tx, ref store.StreamRef, peer string, copyData func() error) error {
	tag, err := to.Exec(ctx, `INSERT INTO urdr_partitions(stream_type,stream_id,state,peer) VALUES($1,$2,'active',$3) ON CONFLICT DO NOTHING`, ref.Type, ref.ID, peer)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var staged bool
		if err := to.QueryRow(ctx, `SELECT state='staged' AND peer=$3 FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2`, ref.Type, ref.ID, peer).Scan(&staged); err != nil {
			return err
		}
		if !staged {
			return errors.New("postgres: conflicting destination")
		}
		return nil
	}
	if err := copyData(); err != nil {
		return err
	}
	if _, err := to.Exec(ctx, `UPDATE urdr_partitions SET state='staged' WHERE stream_type=$1 AND stream_id=$2`, ref.Type, ref.ID); err != nil {
		return err
	}
	return nil
}

// streamCopy identifies the original database and any directory staging
// domain. A direct handoff uses only origin. Export writes the outbox and
// import reads the inbox with the already scoped positions.
type streamCopy struct{ origin, inbox, outbox, bucket string }

func copyStream(ctx context.Context, from, to pgx.Tx, ref store.StreamRef, shard int16, path streamCopy) error {
	origin, inbox, outbox := path.origin, path.inbox, path.outbox
	args := []any{shard, ref.Type, ref.ID}
	var version int64
	var updated, deleted *time.Time
	if inbox != "" {
		if err := from.QueryRow(ctx, `SELECT version,updated_at,deleted_at FROM urdr_transfers WHERE domain=$1 AND stream_id=$2`, inbox, ref.ID).Scan(&version, &updated, &deleted); err != nil {
			return err
		}
	} else if err := from.QueryRow(ctx, `SELECT COALESCE(s.version,0),s.updated_at,d.deleted_at
 FROM (VALUES ($1::int2,$2::text,$3::text)) AS k(shard,stream_type,stream_id)
 LEFT JOIN urdr_streams s USING(shard,stream_type,stream_id)
 LEFT JOIN urdr_deleted d USING(shard,stream_type,stream_id)`, args...).Scan(&version, &updated, &deleted); err != nil {
		return err
	}
	eventsTable, commandsTable := "urdr_imports", "urdr_commands"
	if outbox != "" {
		eventsTable, commandsTable = "urdr_transfer_events", "urdr_transfer_commands"
		if _, err := to.Exec(ctx, `INSERT INTO urdr_transfers(domain,stream_id,version,updated_at,deleted_at,bucket) VALUES($1,$2,$3,$4,$5,$6)`, outbox, ref.ID, version, updated, deleted, path.bucket); err != nil {
			return err
		}
	} else if deleted != nil {
		if _, err := to.Exec(ctx, `INSERT INTO urdr_deleted(shard,stream_type,stream_id,deleted_at) VALUES($1,$2,$3,$4)`, shard, ref.Type, ref.ID, deleted); err != nil {
			return err
		}
	} else if version > 0 {
		if _, err := to.Exec(ctx, `INSERT INTO urdr_streams(stream_type,stream_id,shard,version,updated_at) VALUES($1,$2,$3,$4,$5)`, ref.Type, ref.ID, shard, version, updated); err != nil {
			return err
		}
	}
	var rows pgx.Rows
	var err error
	if inbox != "" {
		rows, err = from.Query(ctx, `SELECT `+historyColumns+`,origin FROM urdr_transfer_events WHERE domain=$1 AND stream_id=$2 ORDER BY version`, inbox, ref.ID)
	} else {
		rows, err = from.Query(ctx, `SELECT `+historyColumns+`,
    COALESCE(NULLIF(origin,''),$4) AS origin FROM `+streamHistory+`
    WHERE shard=$1 AND stream_type=$2 AND stream_id=$3 AND `+notDeletedSQL+` ORDER BY version`, shard, ref.Type, ref.ID, origin)
	}
	if err != nil {
		return err
	}
	count, err := copyRows(ctx, to, eventsTable, rows, origin, outbox)
	if err != nil {
		return err
	}
	if count != version {
		return fmt.Errorf("postgres: copied %d events for version %d", count, version)
	}
	if count > 0 && outbox == "" {
		var complete bool
		if err := to.QueryRow(ctx, `SELECT min(version)=1 AND max(version)=$4 AND count(*)=$4
   FROM urdr_imports WHERE shard=$1 AND stream_type=$2 AND stream_id=$3`, shard, ref.Type, ref.ID, version).Scan(&complete); err != nil {
			return err
		}
		if !complete {
			return errors.New("postgres: imported history is incomplete")
		}
	}
	var commands pgx.Rows
	if inbox != "" {
		commands, err = from.Query(ctx, `SELECT `+outcomeColumns+` FROM urdr_transfer_commands WHERE domain=$1 AND stream_id=$2`, inbox, ref.ID)
	} else {
		commands, err = from.Query(ctx, `SELECT `+outcomeColumns+` FROM urdr_commands WHERE stream_type=$1 AND stream_id=$2`, ref.Type, ref.ID)
	}
	if err != nil {
		return err
	}
	_, err = copyRows(ctx, to, commandsTable, commands, origin, outbox)
	return err
}

// copyRows streams the source query directly into the staging transaction.
// Command tokens already scoped by a prior move keep that original source.
func copyRows(ctx context.Context, to pgx.Tx, table string, rows pgx.Rows, source, domain string) (int64, error) {
	defer rows.Close()
	var columns []string
	for _, field := range rows.FieldDescriptions() {
		columns = append(columns, field.Name)
	}
	if domain != "" {
		columns = append(columns, "domain")
	}
	tokenIndex := slices.Index(columns, "token")
	return to.CopyFrom(ctx, pgx.Identifier{table}, columns, pgx.CopyFromFunc(func() ([]any, error) {
		if !rows.Next() {
			return nil, rows.Err()
		}
		v, err := rows.Values()
		if err != nil {
			return nil, err
		}
		if domain != "" {
			v = append(v, domain)
		}
		if tokenIndex >= 0 && source != "" {
			v[tokenIndex] = store.ScopeOutcome(source, v[tokenIndex].(string))
		}
		return v, nil
	}))
}
