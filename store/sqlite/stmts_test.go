package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
)

func openStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "urdr.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return s
}

// prepared waits until the store has prepared the query.
func (c *stmts) prepared(t *testing.T, query string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.mu.Lock()
		st := c.m[query]
		c.mu.Unlock()
		if st != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%q was not prepared", query)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStatementsRunPreparedAndUnpreparedAlike(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t)
	const query = `SELECT count(*) FROM urdr_events WHERE position > ?`
	var n int
	// The first run is unprepared; the statement is prepared meanwhile.
	if err := s.on(nil).QueryRowContext(ctx, query, 0).Scan(&n); err != nil || n != 0 {
		t.Fatalf("count = %d, %v", n, err)
	}
	s.stmts.prepared(t, query)
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_events (stream_type, stream_id, version, event, data, recorded_at)
			VALUES ('account', '1', 1, 'deposited', x'', 0)`); err != nil {
			return err
		}
		// In a savepoint of the transaction, and on its connection: the
		// insert shows.
		return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			return s.on(tx).QueryRowContext(ctx, query, 0).Scan(&n)
		})
	})
	if err != nil || n != 1 {
		t.Fatalf("count in the transaction = %d, %v; want 1", n, err)
	}
	if err := s.on(nil).QueryRowContext(ctx, query, 0).Scan(&n); err != nil || n != 1 {
		t.Fatalf("count = %d, %v; want 1", n, err)
	}
}

func TestStatementsPastTheLimitRunUnprepared(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t)
	for i := range maxStmts + 10 {
		var n int
		if err := s.on(nil).QueryRowContext(ctx, fmt.Sprintf(`SELECT %d`, i)).Scan(&n); err != nil || n != i {
			t.Fatalf("SELECT %d = %d, %v", i, n, err)
		}
	}
	s.stmts.mu.Lock()
	kept := len(s.stmts.m)
	s.stmts.mu.Unlock()
	if kept != maxStmts {
		t.Errorf("%d statements kept, want %d", kept, maxStmts)
	}
}

func TestClosingWhileStatementsArePrepared(t *testing.T) {
	t.Parallel()
	s := openStore(t)
	for i := range 50 {
		s.stmts.get(fmt.Sprintf(`SELECT %d`, i))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if st := s.stmts.get(`SELECT 1`); st != nil {
		t.Error("a closed store handed out a statement")
	}
}

func TestATransactionsReadsCanRunAtOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openStore(t)
	ref := store.StreamRef{Type: "account", ID: "1"}
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for v := 1; v <= 20; v++ {
			if _, err := tx.ExecContext(ctx, `INSERT INTO urdr_events (stream_type, stream_id, version, event, data, recorded_at)
				VALUES ('account', '1', ?, 'deposited', x'', 0)`, v); err != nil {
				return err
			}
		}
		// An application reading through the transaction from several
		// goroutines, as an inline projection may.
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				for range 20 {
					records, err := store.Collect(s.Load(ctx, ref, store.Range{}))
					if err == nil && len(records) != 20 {
						err = fmt.Errorf("loaded %d events, want 20", len(records))
					}
					if err != nil {
						errs <- err
						return
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		return <-errs
	})
	if err != nil {
		t.Fatal(err)
	}
}
