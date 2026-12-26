package postgres

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/store"
)

// noDeletionRow begins what checkDeletions fails with when the row is missing.
const noDeletionRow = "urdr: no deletion control row"

// checkDeletions keeps deletions out until the transaction ends, and fails it
// with SQLSTATE 40001 when one has committed since its snapshot. A command needs
// it that read a stream or a row of a list and writes nothing to that stream.
// Otherwise PostgreSQL finds no conflict: the deletion reads nothing that the
// command writes, so it lets the command commit as if it had been first.
//
// A command locks one row, of any shard, and a deletion changes them all. The
// rows of streams would not do. A command would then also conflict with every
// other command that writes to a stream that it reads, more often than the
// isolation level makes it.
//
// Every transaction takes this lock after those on the contract and on streams.
//
// $2 is whether the command has a key. One that was decided before takes no lock.
const checkDeletions = `SELECT CASE WHEN c.decides AND count(d) <> 1 THEN ('` + noDeletionRow + ` ' || count(d))::int END
 FROM (SELECT NOT $2::bool OR current_setting('urdr.claim', true) IS NOT DISTINCT FROM 'true' AS decides) c
 LEFT JOIN LATERAL (SELECT FROM urdr_deletions WHERE shard=$1 AND c.decides FOR SHARE) d ON true GROUP BY c.decides`

func readDeletionCheck(br pgx.BatchResults) error {
	_, err := br.Exec()
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && strings.Contains(pgErr.Message, noDeletionRow) {
		return errNoDeletionRow
	}
	return err
}

// errNoDeletionRow reports a shard on which no command can see a deletion.
var errNoDeletionRow = connect.NewError(connect.CodeDataLoss, "a shard has no deletion control record")

// markDeletion waits for the commands that hold checkDeletions and fails those
// that check later on an older snapshot. It runs in the transaction that deletes
// or closes a stream, before it removes anything of it. It first locks the row
// of the stream, as a command does that writes to the stream and also checks for
// deletions.
//
// The lock on the table comes before those on its rows, because a command can
// share a row with others while somebody waits to change it. Commands that follow
// each other would keep the deletion waiting. They queue for the table.
func (s *database) markDeletion(ctx context.Context, tx pgx.Tx, ref store.StreamRef) error {
	if _, err := tx.Exec(ctx, `SELECT FROM urdr_streams WHERE stream_type=$1 AND stream_id=$2 FOR UPDATE`, ref.Type, ref.ID); err != nil {
		return waitedTooLong(err)
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE urdr_deletions IN EXCLUSIVE MODE`); err != nil {
		return waitedTooLong(err)
	}
	tag, err := tx.Exec(ctx, `UPDATE urdr_deletions SET changes=changes+1`)
	if err == nil && tag.RowsAffected() != int64(s.shards) {
		return errNoDeletionRow
	}
	return err
}
