// Package history stores immutable delivery copies outside the event store.
package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

var errMismatch = errors.New("inconsistent history copy")

type Replica struct {
	db       *pgxpool.Pool
	scope    int64
	position func(*v.ClusterRecord) ([]byte, error)
}

func Open(ctx context.Context, db *pgxpool.Pool, source string, position func(*v.ClusterRecord) ([]byte, error)) (*Replica, error) {
	if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS history_sources(
 ref bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text UNIQUE NOT NULL);
 CREATE TABLE IF NOT EXISTS compact_history(
 source bigint, stream_type text, stream text, version bigint, position bytea NOT NULL, kind text NOT NULL, body bytea NOT NULL,
 PRIMARY KEY(source,stream_type,stream,version), UNIQUE(source,position))`); err != nil {
		return nil, err
	}
	r := &Replica{db: db, position: position}
	err := db.QueryRow(ctx, `INSERT INTO history_sources(name) VALUES($1)
 ON CONFLICT(name) DO UPDATE SET name=excluded.name RETURNING ref`, source).Scan(&r.scope)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Replica) Save(ctx context.Context, records []*v.ClusterRecord) error {
	rows := make([][]any, len(records))
	for i, rec := range records {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(rec)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(data)

		position, err := r.position(rec)
		if err != nil {
			return err
		}
		rows[i] = []any{r.scope, rec.GetStreamType(), rec.GetStreamId(), rec.GetVersion(), position, rec.GetEvent().GetEventCase(), append(hash[:], data...)}
	}
	{
		// COPY is atomic. A unique collision may be redelivery after a lost ACK.
		n, err := r.db.CopyFrom(ctx, pgx.Identifier{"compact_history"}, []string{"source", "stream_type", "stream", "version", "position", "kind", "body"}, pgx.CopyFromRows(rows))
		if err == nil {
			if n != int64(len(records)) {
				return errMismatch
			}
			return nil
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			return err
		}
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var batch pgx.Batch
		for _, row := range rows {
			batch.Queue(`INSERT INTO compact_history AS saved VALUES($1,$2,$3,$4,$5,$6,$7)
 ON CONFLICT(source,stream_type,stream,version) DO UPDATE SET body=excluded.body
 WHERE saved.body=excluded.body AND saved.position=excluded.position
 AND saved.kind=excluded.kind`, row...)
		}
		results := tx.SendBatch(ctx, &batch)
		defer func() { _ = results.Close() }()
		for range records {
			tag, err := results.Exec()
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errMismatch
			}
		}
		return results.Close()
	})
}

// Read returns optional history copies. A slow or failed query leaves the
// gateway to read the log.
func (r *Replica) Read(ctx context.Context, ref store.StreamRef, after uint64, limit int) map[uint64]*v.ClusterRecord {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	copies, _ := r.Load(ctx, ref, after, limit)
	return copies
}

// Load reads the stored copies with the caller's deadline and reports any
// failure, including an unreadable record.
func (r *Replica) Load(ctx context.Context, ref store.StreamRef, after uint64, limit int) (map[uint64]*v.ClusterRecord, error) {
	rows, err := r.db.Query(ctx, "SELECT body FROM compact_history WHERE source=$1 AND stream_type=$2 AND stream=$3 AND version>$4 ORDER BY version LIMIT $5", r.scope, ref.Type, ref.ID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	copies := make(map[uint64]*v.ClusterRecord)
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		rec := new(v.ClusterRecord)
		if proto.Unmarshal(checkedBody(data), rec) != nil || !rec.HasEvent() {
			return nil, errMismatch
		}
		copies[rec.GetVersion()] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return copies, nil
}

func checkedBody(data []byte) []byte {
	if len(data) < sha256.Size {
		return nil
	}
	body := data[sha256.Size:]
	hash := sha256.Sum256(body)
	if !bytes.Equal(hash[:], data[:sha256.Size]) {
		return nil
	}
	return body
}
