package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/store"
)

func ExecForTest(ctx context.Context, w store.Writer, q string, args ...any) error {
	return w.(sqlWriter).exec(ctx, q, args...)
}

// Tx unwraps the underlying pgx.Tx from a store.Writer created by *postgres.Store.
// In a command's inline callback it first sends what the callback executed
// through tx, and from then on tx sends each statement as it is executed.
func Tx(tx store.Writer) pgx.Tx {
	switch t := tx.(type) {
	case *pgxTx:
		return t.tx
	case *inlineTx:
		if err := t.Immediately(t.ctx); t.tx == nil {
			// The append could not be sent: no transaction is open.
			return failedTx{err}
		}
		return t.tx
	}
	return nil
}

func QueryForTest(ctx context.Context, w store.Writer, q string, args ...any) (pgx.Rows, error) {
	t := w.(*inlineTx)
	if err := t.flush(ctx); err != nil {
		return nil, err
	}
	return t.tx.Query(ctx, q, args...)
}
func QueryRowForTest(ctx context.Context, w store.Writer, q string, args ...any) pgx.Row {
	t := w.(*inlineTx)
	if err := t.flush(ctx); err != nil {
		return failedRow{err}
	}
	return t.tx.QueryRow(ctx, q, args...)
}
