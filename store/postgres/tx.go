package postgres

import (
	"context"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	_ pgx.Tx = (*begunTx)(nil)
	_ pgx.Tx = (*savepointTx)(nil)
)

// begunTx is a pgx.Tx on a connection whose transaction is already open: the
// store sent BEGIN together with its first statements, where pgx's own Tx
// spends a round trip on BEGIN alone. It follows the rules of the
// transaction pgx begins.
type begunTx struct {
	conn       *pgx.Conn
	savepoints int64
	closed     bool
	// committed is set by commitWith.
	committed bool
	// release is a lease that commitWith gives back in the round trip of
	// COMMIT, after it.
	release *dbLease
}

// commitWith sends the statements of batch and COMMIT together, and read
// reads the statements' results. A failed statement skips COMMIT.
func (tx *begunTx) commitWith(ctx context.Context, batch *pgx.Batch, read func(pgx.BatchResults, []*pgx.QueuedQuery) error) error {
	if tx.closed {
		return pgx.ErrTxClosed
	}
	if batch.Len() == 0 && tx.release == nil {
		err := tx.Commit(ctx)
		tx.committed = err == nil
		return err
	}
	statements := batch.QueuedQueries
	batch.Queue("commit")
	if tx.release != nil {
		// PostgreSQL runs it once the transaction is committed, and not at
		// all when a statement before it or COMMIT fails.
		batch.Queue(releaseLeaseSQL, tx.release.name, tx.release.owner)
	}
	br := tx.conn.SendBatch(ctx, batch)
	tx.closed = true
	if err := read(br, statements); err != nil {
		_ = br.Close()
		return err
	}
	tag, err := br.Exec()
	if err == nil && tx.release != nil {
		// The commit stands whatever becomes of the release: a lease not
		// given back here is released by its holder.
		if _, rerr := br.Exec(); rerr == nil {
			tx.release.released.Store(true)
		}
		_ = br.Close()
	} else if cerr := br.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if tag.String() == "ROLLBACK" {
		return pgx.ErrTxCommitRollback
	}
	tx.committed = true
	return nil
}

// Begin starts a nested transaction, a savepoint.
func (tx *begunTx) Begin(ctx context.Context) (pgx.Tx, error) {
	if tx.closed {
		return nil, pgx.ErrTxClosed
	}
	tx.savepoints++
	if _, err := tx.conn.Exec(ctx, "savepoint sp_"+strconv.FormatInt(tx.savepoints, 10)); err != nil {
		return nil, err
	}
	return &savepointTx{tx: tx, num: tx.savepoints}, nil
}

// Commit commits the transaction. PostgreSQL answers COMMIT in a failed
// transaction with ROLLBACK and no error, which Commit reports as
// pgx.ErrTxCommitRollback.
func (tx *begunTx) Commit(ctx context.Context) error {
	if tx.closed {
		return pgx.ErrTxClosed
	}
	tag, err := tx.conn.Exec(ctx, "commit")
	tx.closed = true
	if err != nil {
		if tx.conn.PgConn().TxStatus() != 'I' {
			_ = tx.conn.Close(ctx)
		}
		return err
	}
	if tag.String() == "ROLLBACK" {
		return pgx.ErrTxCommitRollback
	}
	return nil
}

// Rollback rolls the transaction back. A failed rollback leaves the
// connection in an unknown state, so it is closed.
func (tx *begunTx) Rollback(ctx context.Context) error {
	if tx.closed {
		return pgx.ErrTxClosed
	}
	_, err := tx.conn.Exec(ctx, "rollback")
	tx.closed = true
	if err != nil {
		_ = tx.conn.Close(ctx)
		return err
	}
	return nil
}

func (tx *begunTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error) {
	if tx.closed {
		return 0, pgx.ErrTxClosed
	}
	return tx.conn.CopyFrom(ctx, table, columns, src)
}

func (tx *begunTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if tx.closed {
		return pgx.FailedBatchResults(b, pgx.ErrTxClosed)
	}
	return tx.conn.SendBatch(ctx, b)
}

// LargeObjects returns the large objects of the transaction. pgx builds them
// for its own transactions alone, so this opens one of those as a savepoint,
// which costs a round trip.
func (tx *begunTx) LargeObjects() pgx.LargeObjects {
	if tx.closed {
		return pgx.LargeObjects{}
	}
	tx.savepoints++
	inner, err := tx.conn.BeginTx(context.Background(), pgx.TxOptions{
		BeginQuery: "savepoint sp_" + strconv.FormatInt(tx.savepoints, 10),
	})
	if err != nil {
		return pgx.LargeObjects{}
	}
	return inner.LargeObjects()
}

func (tx *begunTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if tx.closed {
		return nil, pgx.ErrTxClosed
	}
	return tx.conn.Prepare(ctx, name, sql)
}

func (tx *begunTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.closed {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return tx.conn.Exec(ctx, sql, args...)
}

func (tx *begunTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx.closed {
		return closedRows{}, pgx.ErrTxClosed
	}
	return tx.conn.Query(ctx, sql, args...)
}

func (tx *begunTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.closed {
		return closedRows{}
	}
	return tx.conn.QueryRow(ctx, sql, args...)
}

func (tx *begunTx) Conn() *pgx.Conn { return tx.conn }

// savepointTx is a nested transaction of a begunTx.
type savepointTx struct {
	tx     *begunTx
	num    int64
	closed bool
}

func (sp *savepointTx) Begin(ctx context.Context) (pgx.Tx, error) {
	if sp.closed {
		return nil, pgx.ErrTxClosed
	}
	return sp.tx.Begin(ctx)
}

// Commit releases the savepoint.
func (sp *savepointTx) Commit(ctx context.Context) error {
	if sp.closed {
		return pgx.ErrTxClosed
	}
	_, err := sp.tx.Exec(ctx, "release savepoint sp_"+strconv.FormatInt(sp.num, 10))
	sp.closed = true
	return err
}

// Rollback rolls back to the savepoint.
func (sp *savepointTx) Rollback(ctx context.Context) error {
	if sp.closed {
		return pgx.ErrTxClosed
	}
	_, err := sp.tx.Exec(ctx, "rollback to savepoint sp_"+strconv.FormatInt(sp.num, 10))
	sp.closed = true
	return err
}

func (sp *savepointTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error) {
	if sp.closed {
		return 0, pgx.ErrTxClosed
	}
	return sp.tx.CopyFrom(ctx, table, columns, src)
}

func (sp *savepointTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if sp.closed {
		return pgx.FailedBatchResults(b, pgx.ErrTxClosed)
	}
	return sp.tx.SendBatch(ctx, b)
}

func (sp *savepointTx) LargeObjects() pgx.LargeObjects {
	if sp.closed {
		return pgx.LargeObjects{}
	}
	return sp.tx.LargeObjects()
}

func (sp *savepointTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if sp.closed {
		return nil, pgx.ErrTxClosed
	}
	return sp.tx.Prepare(ctx, name, sql)
}

func (sp *savepointTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if sp.closed {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return sp.tx.Exec(ctx, sql, args...)
}

func (sp *savepointTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if sp.closed {
		return closedRows{}, pgx.ErrTxClosed
	}
	return sp.tx.Query(ctx, sql, args...)
}

func (sp *savepointTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if sp.closed {
		return closedRows{}
	}
	return sp.tx.QueryRow(ctx, sql, args...)
}

func (sp *savepointTx) Conn() *pgx.Conn { return sp.tx.Conn() }

// closedRows is the result of a query on a closed transaction.
type closedRows struct{}

func (closedRows) Close()                                       {}
func (closedRows) Err() error                                   { return pgx.ErrTxClosed }
func (closedRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (closedRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (closedRows) Next() bool                                   { return false }
func (closedRows) Scan(...any) error                            { return pgx.ErrTxClosed }
func (closedRows) Values() ([]any, error)                       { return nil, pgx.ErrTxClosed }
func (closedRows) RawValues() [][]byte                          { return nil }
func (closedRows) Conn() *pgx.Conn                              { return nil }
func (closedRows) TypeMap() *pgtype.Map                         { return nil }

// failedTx is the pgx.Tx of a transaction that could not be opened: every
// call of it fails with err.
type failedTx struct{ err error }

func (tx failedTx) Begin(context.Context) (pgx.Tx, error) { return nil, tx.err }
func (tx failedTx) Commit(context.Context) error          { return tx.err }
func (tx failedTx) Rollback(context.Context) error        { return tx.err }
func (tx failedTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, tx.err
}
func (tx failedTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return failedBatch(tx) }
func (tx failedTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (tx failedTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, tx.err
}
func (tx failedTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, tx.err
}
func (tx failedTx) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, tx.err }
func (tx failedTx) QueryRow(context.Context, string, ...any) pgx.Row        { return failedRow(tx) }
func (tx failedTx) Conn() *pgx.Conn                                         { return nil }

type failedBatch struct{ err error }

func (b failedBatch) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, b.err }
func (b failedBatch) Query() (pgx.Rows, error)         { return nil, b.err }
func (b failedBatch) QueryRow() pgx.Row                { return failedRow(b) }
func (b failedBatch) Close() error                     { return b.err }
func (b failedBatch) Tx() pgx.Tx                       { return nil }
