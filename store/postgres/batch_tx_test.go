package postgres_test

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// What the store's one-round-trip transactions rely on: PostgreSQL runs a
// batch without BEGIN as one transaction at the isolation level its first
// statement names, rolls it back itself when a statement fails, and reports
// a failure of the commit when the batch is closed.
func TestABatchWithoutBeginIsOneSerializableTransaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	if _, err := pool.Exec(ctx, `CREATE TABLE once (id int PRIMARY KEY, u int, CONSTRAINT once_u UNIQUE (u) DEFERRABLE INITIALLY DEFERRED)`); err != nil {
		t.Fatal(err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	const setting = `SELECT current_setting('transaction_isolation'), current_setting('enable_seqscan'), txid_current()`
	send := func(statements ...string) (levels []string, txids []int64, err error) {
		var batch pgx.Batch
		batch.Queue(`SET transaction_isolation TO 'serializable'`)
		batch.Queue(`SELECT set_config('enable_seqscan', 'off', true)`)
		for _, s := range statements {
			batch.Queue(s)
		}
		br := conn.SendBatch(ctx, &batch)
		for range 2 {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return nil, nil, err
			}
		}
		for _, s := range statements {
			if s != setting {
				if _, err := br.Exec(); err != nil {
					_ = br.Close()
					return levels, txids, err
				}
				continue
			}
			var level, seqscan string
			var txid int64
			if err := br.QueryRow().Scan(&level, &seqscan, &txid); err != nil {
				_ = br.Close()
				return levels, txids, err
			}
			levels, txids = append(levels, level+" "+seqscan), append(txids, txid)
		}
		return levels, txids, br.Close()
	}
	rows := func() (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM once`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	idle := func(what string) {
		t.Helper()
		if status := conn.Conn().PgConn().TxStatus(); status != 'I' {
			t.Errorf("%s left the connection in the state %c, want idle", what, status)
		}
	}

	levels, txids, err := send(setting, `INSERT INTO once VALUES (1, 1)`, setting)
	if err != nil || len(levels) != 2 || levels[0] != "serializable off" || levels[1] != levels[0] || txids[0] != txids[1] {
		t.Errorf("a batch ran at %q in the transactions %v, %v; want serializable without sequential scans in one transaction", levels, txids, err)
	}
	idle("a batch")
	if n := rows(); n != 1 {
		t.Errorf("%d rows after a batch, want its 1 committed", n)
	}

	if _, _, err := send(`INSERT INTO once VALUES (2, 2)`, `INSERT INTO once VALUES (1, 3)`, `INSERT INTO once VALUES (4, 4)`); err == nil {
		t.Error("a batch with a failing statement succeeded")
	}
	idle("a batch with a failing statement")
	if n := rows(); n != 1 {
		t.Errorf("%d rows after a batch with a failing statement, want none of its rows", n)
	}

	// The deferred constraint fails when the transaction commits.
	if _, _, err := send(`INSERT INTO once VALUES (5, 5), (6, 5)`, setting); err == nil {
		t.Error("a batch whose commit fails reported no error")
	}
	idle("a batch whose commit fails")
	if n := rows(); n != 1 {
		t.Errorf("%d rows after a batch whose commit failed, want none of its rows", n)
	}

	// The settings were the transaction's alone.
	var level, seqscan string
	if err := conn.QueryRow(ctx, `SELECT current_setting('transaction_isolation'), current_setting('enable_seqscan')`).Scan(&level, &seqscan); err != nil || level != "read committed" || seqscan != "on" {
		t.Errorf("after the batches the session is at %s with sequential scans %s, %v; want read committed and on", level, seqscan, err)
	}
}
