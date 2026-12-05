package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/mashiro/urdr/mysql"
	"github.com/mashiro/urdr/mysql/mysqltest"
	"github.com/mashiro/urdr/store"
)

func migrated(t *testing.T) *mysql.Store {
	t.Helper()
	s := mysqltest.Open(t)
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return s
}

func write(stream string, expected uint64) store.Append {
	return store.Append{Writes: []store.Write{{
		Stream:   store.StreamRef{Type: "account", ID: stream},
		Expected: expected,
		Events:   []store.NewEvent{{Case: "deposited", Data: []byte{1}}},
	}}}
}

func none(context.Context, *sql.Tx, []store.Record) error { return nil }

func count(t *testing.T, s *mysql.Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMigrateRefusesAnotherIsolationLevel(t *testing.T) {
	t.Parallel()
	dsn := mysqltest.DSN(t)
	// As an application that opens the database without mysql.Open.
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	err = mysql.New(db).Migrate(t.Context(), nil)
	if err == nil || !strings.Contains(err.Error(), "READ-COMMITTED") {
		t.Fatalf("Migrate at the server's REPEATABLE READ = %v, want it refused", err)
	}
}

// Keys compare byte by byte: MySQL's default collations fold case and
// accents and ignore trailing spaces.
func TestKeysCompareByteByByte(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	for _, id := range []string{"a", "A", "á", "a "} {
		if _, err := s.Append(ctx, write(id, 0), none); err != nil {
			t.Fatalf("stream %q: %v", id, err)
		}
	}
	for _, id := range []string{"a", "A", "á", "a "} {
		var records []store.Record
		for r, err := range s.Load(ctx, store.StreamRef{Type: "account", ID: id}, store.Range{}) {
			if err != nil {
				t.Fatal(err)
			}
			records = append(records, r)
		}
		if len(records) != 1 || records[0].Stream.ID != id {
			t.Fatalf("stream %q holds %+v; want its one event", id, records)
		}
	}
	if _, err := s.Append(ctx, write("a", 0), none); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("Append at a taken version = %v, want ErrVersionConflict", err)
	}
}

// ledger is the table of the projection the tests rebuild.
func resetLedger(v *store.ProjectionVersion, s *mysql.Store) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		for _, stmt := range []string{`DROP TABLE IF EXISTS ledger`, `CREATE TABLE ledger (position BIGINT PRIMARY KEY, generation INT NOT NULL)`} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if v == nil {
			return nil
		}
		return s.SetProjectionVersion(ctx, tx, "ledger", *v)
	}
}

func fillLedger(generation int) func(context.Context, *sql.Tx, []store.Record) error {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		for _, r := range records {
			if _, err := tx.ExecContext(ctx, `INSERT INTO ledger (position, generation) VALUES (?, ?)`, int64(r.Position), generation); err != nil {
				return err
			}
		}
		return nil
	}
}

func version(t *testing.T, s *mysql.Store) (store.ProjectionVersion, bool) {
	t.Helper()
	tx, err := s.DB().BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	v, ok, err := s.ProjectionVersion(t.Context(), tx, "ledger")
	if err != nil {
		t.Fatal(err)
	}
	return v, ok
}

// Replay builds the projection's tables in another database and puts them
// in place at once: a failing rebuild leaves the old ones as they were,
// with their version.
func TestReplayPutsTheTablesInPlaceAtOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	for i := range uint64(3) {
		if _, err := s.Append(ctx, write("a", i), none); err != nil {
			t.Fatal(err)
		}
	}
	tables := []string{"ledger"}
	if err := s.Replay(ctx, "ledger", []string{"account"}, tables, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s), fillLedger(1)); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 1`); n != 3 {
		t.Fatalf("the ledger has %d rows, want the 3 events", n)
	}
	if v, ok := version(t, s); !ok || v.Version != 1 || v.Digest != "one" {
		t.Fatalf("version = %+v, %v; want 1", v, ok)
	}

	// A rebuild that fails half way: the DDL and the rows it wrote are in
	// the other database, and gone with it.
	unlucky := errors.New("unlucky")
	err := s.Replay(ctx, "ledger", []string{"account"}, tables, resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s),
		func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
			if err := fillLedger(2)(ctx, tx, records[:1]); err != nil {
				return err
			}
			return unlucky
		})
	if !errors.Is(err, unlucky) {
		t.Fatalf("Replay = %v, want the handler's error", err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 1`); n != 3 {
		t.Fatalf("after a failed rebuild the ledger has %d rows of the first build, want 3", n)
	}
	if v, _ := version(t, s); v.Version != 1 {
		t.Fatalf("after a failed rebuild the version is %+v, want 1", v)
	}

	if err := s.Replay(ctx, "ledger", []string{"account"}, tables, resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s), fillLedger(2)); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 2`); n != 3 {
		t.Fatalf("the rebuilt ledger has %d rows, want 3", n)
	}
	if v, _ := version(t, s); v.Version != 2 || v.Digest != "two" {
		t.Fatalf("version = %+v, want 2", v)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_rebuilds`); n != 0 {
		t.Fatalf("%d rows left in urdr_rebuilds", n)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'urdr\_swapped\_%'`); n != 0 {
		t.Fatalf("%d marks left of the tables put in place", n)
	}
	// Appends go on, and the events are read.
	if _, err := s.Append(ctx, write("a", 3), none); err != nil {
		t.Fatal(err)
	}
	if records, _, err := s.ReadAfter(ctx, 0, 10); err != nil || len(records) != 4 {
		t.Fatalf("ReadAfter = %d events, %v; want 4", len(records), err)
	}
}

// Reset with the projection's tables rebuilds them empty and starts the
// projection over, in one step.
func TestResetStartsTheProjectionOver(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	for i := range uint64(2) {
		if _, err := s.Append(ctx, write("a", i), none); err != nil {
			t.Fatal(err)
		}
	}
	tables := []string{"ledger"}
	if err := s.Reset(ctx, "ledger", tables, resetLedger(nil, s)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, fillLedger(1)); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	if err := s.Reset(ctx, "ledger", tables, resetLedger(nil, s)); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger`); n != 0 {
		t.Fatalf("the reset ledger has %d rows", n)
	}
	if p, err := s.Progress(ctx, "ledger"); err != nil || p.Position != 0 || p.Behind != 2 {
		t.Fatalf("progress = %+v, %v; want it started over", p, err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, fillLedger(2)); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 2`); n != 2 {
		t.Fatalf("the ledger has %d rows, want 2", n)
	}
}

// A process that stops between putting the tables in place and recording
// what changes with them leaves a row of urdr_rebuilds, and the mark the
// tables came with: the next process to look makes the changes.
func TestWhatARebuildLeftIsFinished(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	for i := range uint64(2) {
		if _, err := s.Append(ctx, write("a", i), none); err != nil {
			t.Fatal(err)
		}
	}
	tables := []string{"ledger"}
	if err := s.Replay(ctx, "ledger", []string{"account"}, tables, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s), fillLedger(1)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, none); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	leave := func(token string, swapped bool) {
		t.Helper()
		if _, err := s.DB().ExecContext(ctx, `INSERT INTO urdr_rebuilds (name, token, starts_over, versioned, version, digest) VALUES ('ledger', ?, TRUE, TRUE, 2, 'two')`, token); err != nil {
			t.Fatal(err)
		}
		if swapped {
			if _, err := s.DB().ExecContext(ctx, "CREATE TABLE urdr_swapped_"+token+" (id INT PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
		}
	}

	// It stopped before the tables were put in place: nothing changes.
	leave("aaaa", false)
	if v, _ := version(t, s); v.Version != 1 {
		t.Fatalf("version = %+v, want 1: the tables were not put in place", v)
	}
	if p, err := s.Progress(ctx, "ledger"); err != nil || p.Position != 2 {
		t.Fatalf("progress = %+v, %v; want it where it was", p, err)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_rebuilds`); n != 0 {
		t.Fatalf("%d rows left in urdr_rebuilds", n)
	}

	// It stopped after: the projection does not advance until the
	// changes are made, and the next process to ask makes them.
	leave("bbbb", true)
	if v, _ := version(t, s); v.Version != 2 || v.Digest != "two" {
		t.Fatalf("version = %+v, want the one the tables came with", v)
	}
	if p, err := s.Progress(ctx, "ledger"); err != nil || p.Position != 0 {
		t.Fatalf("progress = %+v, %v; want it started over", p, err)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_rebuilds`) + count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'urdr\_swapped\_%'`); n != 0 {
		t.Fatalf("%d rows and marks left", n)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, none); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v; want the events again", n, err)
	}
}
