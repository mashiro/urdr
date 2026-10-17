// Package sqlmigration holds data migrations shared by the SQL adapters.
package sqlmigration

import (
	"context"
	"database/sql"

	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
)

// Rejections replaces the old code/message columns with binary
// google.rpc.Status values. The caller checks that code exists and holds
// the migration transaction. binaryType is the adapter's SQL type for
// bytes (bytea or BLOB).
func Rejections(ctx context.Context, tx *sql.Tx, binaryType string) error {
	if _, err := tx.ExecContext(ctx, `ALTER TABLE urdr_commands ADD COLUMN rejection `+binaryType); err != nil {
		return err
	}
	if err := copyRejections(ctx, tx); err != nil {
		return err
	}
	for _, column := range []string{"code", "message"} {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE urdr_commands DROP COLUMN `+column); err != nil {
			return err
		}
	}
	return nil
}

func copyRejections(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT key, code, message FROM urdr_commands WHERE code <> 0`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	type rejection struct {
		key  string
		data []byte
	}
	// Buffer the rows so the result set can close before updates use the
	// same transaction connection, as PostgreSQL requires.
	var rejections []rejection
	for rows.Next() {
		var key string
		status := new(statuspb.Status)
		if err := rows.Scan(&key, &status.Code, &status.Message); err != nil {
			return err
		}
		data, err := proto.Marshal(status)
		if err != nil {
			return err
		}
		rejections = append(rejections, rejection{key, data})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	// Both adapters accept $N parameters, so this statement is shared.
	for _, r := range rejections {
		if _, err := tx.ExecContext(ctx, `UPDATE urdr_commands SET rejection = $1 WHERE key = $2`, r.data, r.key); err != nil {
			return err
		}
	}
	return nil
}
