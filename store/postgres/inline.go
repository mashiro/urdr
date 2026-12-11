package postgres

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// inlineTx is the store.Tx of a command's inline callback. It keeps what
// the callback executes and sends it as one batch: before the callback's
// next read, or with what ends the transaction, so that the statements of a
// callback that only writes cost no round trip of their own. A kept
// statement that fails is reported by what sends it, and fails the append.
//
// Once the callback has taken pgx's transaction (Tx), its statements are
// sent as they are executed: what it does there, such as a savepoint, has
// its place among them.
type inlineTx struct {
	pgxTx
	// ctx is the callback's, for a flush that Tx makes.
	ctx    context.Context
	batch  pgx.Batch
	direct bool
	// begin is set while the callback runs before its append is sent, and
	// sends the append when the callback needs its transaction: for a read,
	// or for pgx's transaction. It sets tx.
	begin func(context.Context) error
	// failed is the failure of a statement that was sent.
	failed error
	// scripts keeps statements without arguments apart, in script, and sends
	// them as one query: a schema is several statements in one Exec, which
	// a batch does not take.
	scripts bool
	script  []string
	// versions holds the versions of projections read with the
	// transaction's BEGIN, each for the one read that asks for it before
	// the transaction writes it.
	versions map[string]readVersion
}

func (t *inlineTx) Exec(ctx context.Context, sql string, args ...any) error {
	if t.failed != nil {
		return t.failed
	}
	if t.direct {
		return t.pgxTx.Exec(ctx, sql, args...)
	}
	if t.scripts && len(args) == 0 {
		// After what was executed before it.
		if t.batch.Len() > 0 {
			if err := t.flush(ctx); err != nil {
				return err
			}
		}
		t.script = append(t.script, sql)
		return nil
	}
	if err := t.sendScript(ctx); err != nil {
		return err
	}
	t.batch.Queue(sql, args...)
	return nil
}

// statementsApart separates the statements of one query. The line break
// before it ends a comment that a statement ends in.
const statementsApart = "\n;\n"

// sendScript sends the kept statements without arguments as one query.
func (t *inlineTx) sendScript(ctx context.Context) error {
	if t.failed != nil || len(t.script) == 0 {
		return t.failed
	}
	script := strings.Join(t.script, statementsApart)
	t.script = nil
	_, t.failed = t.tx.Exec(ctx, script)
	return t.failed
}

func (t *inlineTx) Query(ctx context.Context, sql string, args ...any) (store.Rows, error) {
	if err := t.flush(ctx); err != nil {
		return nil, err
	}
	return t.pgxTx.Query(ctx, sql, args...)
}

func (t *inlineTx) QueryRow(ctx context.Context, sql string, args ...any) store.Row {
	if err := t.flush(ctx); err != nil {
		return failedRow{err}
	}
	return t.pgxTx.QueryRow(ctx, sql, args...)
}

// Immediately sends the kept statements, and has Exec send each statement
// as it is executed from then on.
func (t *inlineTx) Immediately(ctx context.Context) error {
	err := t.flush(ctx)
	t.direct = true
	return err
}

// run runs the callback. A statement of it that was sent and failed is the
// callback's failure, whatever the callback returned.
func (t *inlineTx) run(callback func() error) error {
	err := callback()
	if t.failed != nil {
		return t.failed
	}
	return err
}

// flush sends the kept statements, after the append when that is not sent
// yet.
func (t *inlineTx) flush(ctx context.Context) error {
	if begin := t.begin; begin != nil && t.failed == nil {
		t.begin = nil
		t.failed = begin(ctx)
	}
	if err := t.sendScript(ctx); err != nil || t.batch.Len() == 0 {
		return err
	}
	batch := t.take()
	br := t.tx.SendBatch(ctx, batch)
	err := readKept(br, batch.QueuedQueries)
	if cerr := br.Close(); err == nil {
		err = cerr
	}
	t.failed = err
	return err
}

// take returns the kept statements and keeps none.
func (t *inlineTx) take() *pgx.Batch {
	batch := t.batch
	t.batch = pgx.Batch{}
	return &batch
}

// readKept reads the results of a batch of kept statements.
func readKept(br pgx.BatchResults, statements []*pgx.QueuedQuery) error {
	for range statements {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

type failedRow struct{ err error }

func (r failedRow) Scan(...any) error { return r.err }
