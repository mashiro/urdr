package sqlite_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlite/sqlitetest"
)

// While another connection holds the database's write lock, an append
// waits for it for the busy timeout (ten seconds) and then fails with an
// error that is transient, storing nothing; once the lock is released
// the store appends again.
func TestAnAppendFailsWhileTheDatabaseStaysLocked(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "urdr.db")
	s := sqlitetest.Open(t, path)
	if err := s.Migrate(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TABLE held (id INTEGER PRIMARY KEY)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	one := store.Append{Writes: []store.Write{{
		Stream: store.StreamRef{Type: "account", ID: "1"},
		Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}},
	}}}
	none := func(context.Context, *sql.Tx, []store.Record) error { return nil }

	// Another process's connection takes the write lock and keeps it.
	conn, err := sqlitetest.Open(t, path).DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO held (id) VALUES (1)`); err != nil {
		t.Fatal(err)
	}

	began := time.Now()
	_, err = s.Append(ctx, one, none)
	if err == nil {
		t.Fatal("Append succeeded while another connection held the write lock")
	}
	if !s.IsTransient(err) {
		t.Errorf("Append = %v, want an error that is transient (the database is busy)", err)
	}
	if waited := time.Since(began); waited < 5*time.Second || waited > 30*time.Second {
		t.Errorf("Append failed after %v, want it to wait for the lock for the busy timeout, ten seconds", waited)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	if records, _, err := s.ReadAfter(ctx, 0, 10); err != nil || len(records) != 0 {
		t.Fatalf("the log has %d events, %v; want none stored by the append that failed", len(records), err)
	}

	// The lock released, the same append goes through.
	if records, err := s.Append(ctx, one, none); err != nil || len(records) != 1 {
		t.Fatalf("Append after the lock was released = %v, %v; want its event", records, err)
	}
	if records, _, err := s.ReadAfter(ctx, 0, 10); err != nil || len(records) != 1 {
		t.Errorf("the log has %d events, %v; want the one appended", len(records), err)
	}
}
