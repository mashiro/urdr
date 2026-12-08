package mysql_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	sqldriver "database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/mysql"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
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

// versionless is apply as Advance takes it, for a projection without a
// version.
func versionless(apply func(context.Context, *sql.Tx, []store.Record) error) store.AdvanceFunc {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, apply(ctx, tx, records)
	}
}

func count(t *testing.T, s *mysql.Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Migrate refuses connections that are not set up as Connector's are,
// each for what the store would get wrong on them.
func TestMigrateRefusesOtherSettings(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		set  func(*driver.Config)
		want string
	}{
		"isolation":  {func(cfg *driver.Config) { delete(cfg.Params, "transaction_isolation") }, "READ-COMMITTED"},
		"time zone":  {func(cfg *driver.Config) { cfg.Params["time_zone"] = "'+09:00'" }, "time_zone"},
		"sql_mode":   {func(cfg *driver.Config) { cfg.Params["sql_mode"] = "'NO_ENGINE_SUBSTITUTION'" }, "sql_mode"},
		"charset":    {func(cfg *driver.Config) { cfg.Params["charset"] = "latin1" }, "character set"},
		"found rows": {func(cfg *driver.Config) { cfg.ClientFoundRows = true }, "clientFoundRows"},
		"as needed":  {func(*driver.Config) {}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := driver.ParseDSN(mysqltest.DSN(t))
			if err != nil {
				t.Fatal(err)
			}
			// As an application that opens the database without
			// mysql.Open, with what the store needs.
			cfg.Params = map[string]string{"transaction_isolation": "'READ-COMMITTED'", "time_zone": "'+00:00'"}
			c.set(cfg)
			db, err := sql.Open("mysql", cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			err = mysql.New(db).Migrate(t.Context(), nil)
			switch {
			case c.want == "" && err != nil:
				t.Fatalf("Migrate = %v", err)
			case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
				t.Fatalf("Migrate = %v, want it refused for its %s", err, c.want)
			}
		})
	}
}

// Connector sets what the store needs whatever the data source name
// says: the time zone (the database's clock is converted from it), the
// strict sql_mode (a value longer than its column is refused, not cut)
// and the count of rows changed (a statement that changes nothing
// reports none).
func TestConnectorSetsWhatTheStoreNeeds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg, err := driver.ParseDSN(mysqltest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ClientFoundRows = true
	cfg.Params = map[string]string{"time_zone": "'+09:00'", "sql_mode": "'NO_ENGINE_SUBSTITUTION'", "transaction_isolation": "'SERIALIZABLE'"}
	s := mysqltest.OpenDSN(t, cfg.FormatDSN())
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var zone, mode, level string
	if err := s.DB().QueryRowContext(ctx, `SELECT @@session.time_zone, @@session.sql_mode, @@transaction_isolation`).Scan(&zone, &mode, &level); err != nil {
		t.Fatal(err)
	}
	if zone != "+00:00" || level != "READ-COMMITTED" || !strings.Contains(mode, "STRICT_ALL_TABLES") || !strings.Contains(mode, "NO_ENGINE_SUBSTITUTION") {
		t.Fatalf("time_zone = %s, transaction_isolation = %s, sql_mode = %s", zone, level, mode)
	}
	var now int64
	if err := s.DB().QueryRowContext(ctx, `SELECT `+mysql.Dialect.Now()).Scan(&now); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(time.UnixMicro(now)).Abs(); d > time.Minute {
		t.Fatalf("the database's clock reads %v, %v from this one's", time.UnixMicro(now), d)
	}

	// A position that another process moved is told by the row count.
	res, err := s.DB().ExecContext(ctx, `UPDATE urdr_log SET seq = seq WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("an update that changes nothing reports %d rows, %v", n, err)
	}

	// Two ids that differ after the column's length are not one stream.
	long := strings.Repeat("x", 512)
	if _, err := s.Append(ctx, write(long, 0), store.Inline{}); err != nil {
		t.Fatalf("a stream id of 512 characters: %v", err)
	}
	if _, err := s.Append(ctx, write(long+"a", 0), store.Inline{}); err == nil || errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("Append to a stream id of 513 characters = %v, want it refused for its length", err)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_events`); n != 1 {
		t.Fatalf("%d events, want the one", n)
	}
	// The longest command id and timer name fit.
	key := "app/" + strings.Repeat("k", 764)
	timer := store.TimerName("reactor", "pkg.Command", strings.Repeat("t", 768-len("reactor/pkg.Command/")))
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	err = s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timer, Position: 1,
		Schedule: &store.Scheduled{Key: key, Command: "pkg.Command", Data: []byte{1}, Due: time.Now().Add(time.Hour)}})
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		t.Fatalf("a timer and a command id of 768 characters: %v", err)
	}
	if scheduled, err := s.Schedules(ctx, store.ScheduleFilter{Reactor: "reactor"}); err != nil || len(scheduled) != 1 || scheduled[0].Key != key || scheduled[0].Timer != timer {
		t.Fatalf("Schedules = %+v, %v; want the command under its timer", scheduled, err)
	}
}

// The data source name's sql_mode is one bare mode, as SET takes it, or
// a quoted list; STRICT_ALL_TABLES is added to either. What is neither
// is refused rather than run as SQL on every connection.
func TestConnectorTakesTheNamesSQLMode(t *testing.T) {
	t.Parallel()
	for value, want := range map[string][]string{
		"TRADITIONAL":                 {"STRICT_TRANS_TABLES", "NO_ZERO_DATE", "STRICT_ALL_TABLES"},
		"ansi":                        {"ANSI_QUOTES", "STRICT_ALL_TABLES"},
		"'ANSI,NO_ZERO_DATE'":         {"ANSI_QUOTES", "NO_ZERO_DATE", "STRICT_ALL_TABLES"},
		`"NO_ENGINE_SUBSTITUTION"`:    {"NO_ENGINE_SUBSTITUTION", "STRICT_ALL_TABLES"},
		"''":                          {"STRICT_ALL_TABLES"},
		"ANSI,TRADITIONAL":            nil,
		"":                            nil,
		"@@global.sql_mode":           nil,
		"'ANSI'), time_zone=('+09:00": nil,
		"(SELECT 'ANSI')":             nil,
	} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			cfg, err := driver.ParseDSN(mysqltest.DSN(t))
			if err != nil {
				t.Fatal(err)
			}
			cfg.Params = map[string]string{"sql_mode": value}
			c, err := mysql.Connector(cfg.FormatDSN())
			if want == nil {
				if err == nil || !strings.Contains(err.Error(), "sql_mode") {
					t.Fatalf("Connector = %v, want the sql_mode refused", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(c)
			t.Cleanup(func() { _ = db.Close() })
			var mode string
			if err := db.QueryRowContext(t.Context(), `SELECT @@session.sql_mode`).Scan(&mode); err != nil {
				t.Fatalf("a connection with sql_mode=%s: %v", value, err)
			}
			for _, m := range want {
				if !strings.Contains(mode, m) {
					t.Errorf("sql_mode = %s, want %s in it", mode, m)
				}
			}
			if err := mysql.New(db).Migrate(t.Context(), nil); err != nil {
				t.Fatalf("Migrate: %v", err)
			}
		})
	}
}

// Migrate runs where every table must have a primary key, as managed
// servers are often set up, and so does a rebuild.
func TestMigrateWithPrimaryKeysRequired(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg, err := driver.ParseDSN(mysqltest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Params = map[string]string{"sql_require_primary_key": "ON"}
	s := mysqltest.OpenDSN(t, cfg.FormatDSN())
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, write("a", 0), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(ctx, "ledger", []string{"ledger"}, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, false, versionless(fillLedger(1))); err != nil || n != 1 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
}

// Keys compare byte by byte: MySQL's default collations fold case and
// accents and ignore trailing spaces.
func TestKeysCompareByteByByte(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	for _, id := range []string{"a", "A", "á", "a "} {
		if _, err := s.Append(ctx, write(id, 0), store.Inline{}); err != nil {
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
	if _, err := s.Append(ctx, write("a", 0), store.Inline{}); !errors.Is(err, store.ErrVersionConflict) {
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
		if _, err := s.Append(ctx, write("a", i), store.Inline{}); err != nil {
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
	if _, err := s.Append(ctx, write("a", 3), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	if records, _, err := s.ReadAfter(ctx, 0, 10); err != nil || len(records) != 4 {
		t.Fatalf("ReadAfter = %d events, %v; want 4", len(records), err)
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
		if _, err := s.Append(ctx, write("a", i), store.Inline{}); err != nil {
			t.Fatal(err)
		}
	}
	tables := []string{"ledger"}
	if err := s.Replay(ctx, "ledger", []string{"account"}, tables, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s), fillLedger(1)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, false, versionless(none)); err != nil || n != 2 {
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
	if n, _, err := s.Advance(ctx, "ledger", 10, false, versionless(none)); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v; want the events again", n, err)
	}
}

// built is a ledger at version 1 that applied the two events appended.
func built(t *testing.T) *mysql.Store {
	t.Helper()
	ctx := t.Context()
	s := migrated(t)
	for i := range uint64(2) {
		if _, err := s.Append(ctx, write("a", i), store.Inline{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Reset(ctx, "ledger", []string{"ledger"}, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, false, versionless(fillLedger(1))); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	return s
}

// asBuilt fails the test unless the ledger, its version and the
// projection's place are those of built: no rebuild took effect.
func asBuilt(t *testing.T, s *mysql.Store) {
	t.Helper()
	// Reading the version finishes what a rebuild left.
	if v, _ := version(t, s); v.Version != 1 {
		t.Errorf("version = %+v, want 1", v)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 1`); n != 2 {
		t.Errorf("the ledger has %d rows of the first build, want 2", n)
	}
	if p, err := s.Progress(t.Context(), "ledger"); err != nil || p.Position != 2 {
		t.Errorf("progress = %+v, %v; want it where it was", p, err)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_rebuilds`); n != 0 {
		t.Errorf("%d rows left in urdr_rebuilds", n)
	}
}

// rebuilt fails the test unless the ledger is empty at version 2 and the
// projection starts over: the reset took effect, whole.
func rebuilt(t *testing.T, s *mysql.Store) {
	t.Helper()
	if v, _ := version(t, s); v.Version != 2 {
		t.Errorf("version = %+v, want 2", v)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger`); n != 0 {
		t.Errorf("the ledger has %d rows, want none", n)
	}
	if p, err := s.Progress(t.Context(), "ledger"); err != nil || p.Position != 0 {
		t.Errorf("progress = %+v, %v; want it started over", p, err)
	}
	if n := count(t, s, `SELECT count(*) FROM urdr_rebuilds`); n != 0 {
		t.Errorf("%d rows left in urdr_rebuilds", n)
	}
}

// lockHolder is the id of the connection that holds the store's session
// lock named, or 0.
func lockHolder(t *testing.T, s *mysql.Store, name string) int64 {
	t.Helper()
	var id sql.NullInt64
	if err := s.DB().QueryRowContext(t.Context(), `SELECT IS_USED_LOCK(CONCAT('urdr:', SHA2(CONCAT(DATABASE(), ':', ?), 224)))`, name).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id.Int64
}

// A Reset that is cancelled while its RENAME TABLE waits for a
// transaction using the old table either did not happen or happened
// whole: the server may still rename the tables after the caller gave
// up, and then the version and the projection's place change with them.
func TestACancelledSwapHappensWholeOrNotAtAll(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := built(t)
	// A transaction that read the ledger keeps the rename waiting.
	reader, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback() }()
	var n int
	if err := reader.QueryRowContext(ctx, `SELECT count(*) FROM ledger`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.Reset(rctx, "ledger", []string{"ledger"}, resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s))
	}()
	for deadline := time.Now().Add(20 * time.Second); count(t, s, `
		SELECT count(*) FROM information_schema.processlist
		WHERE db = DATABASE() AND info LIKE 'RENAME TABLE%' AND state = 'Waiting for table metadata lock'`) == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the rename did not wait for the transaction reading the ledger")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	time.Sleep(300 * time.Millisecond)
	if err := reader.Rollback(); err != nil {
		t.Fatal(err)
	}
	err = <-done
	// The rename ends, one way or the other, with the session that ran
	// it.
	for deadline := time.Now().Add(20 * time.Second); lockHolder(t, s, "urdr:rebuild:ledger") != 0; {
		if time.Now().After(deadline) {
			t.Fatal("the session of the rebuild did not end")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if count(t, s, `SELECT count(*) FROM ledger`) == 0 {
		t.Logf("Reset = %v, and the tables are in place", err)
		rebuilt(t, s)
	} else {
		t.Logf("Reset = %v, and the tables are as they were", err)
		if err == nil {
			t.Error("Reset reported no error and changed nothing")
		}
		asBuilt(t, s)
	}
	// The projection goes on, from wherever it is.
	for {
		n, busy, err := s.Advance(ctx, "ledger", 10, false, versionless(fillLedger(2)))
		if err != nil || busy {
			t.Fatalf("Advance = %d, busy %v, %v", n, busy, err)
		}
		if n == 0 {
			break
		}
	}
	if n := count(t, s, `SELECT count(*) FROM ledger`); n != 2 {
		t.Fatalf("the ledger has %d rows, want the 2 events", n)
	}
}

// A batch the projection is applying when its tables are reset is not
// applied to the new tables, which the projection then fills from the
// first event: the reset waits for it. A round that is passed the
// version (versioned) is passed the one recorded as its events are read,
// and the next round the new tables'.
func TestAResetWaitsForTheBatchBeingApplied(t *testing.T) {
	t.Parallel()
	t.Run("versionless", func(t *testing.T) { t.Parallel(); testAResetWaitsForTheBatchBeingApplied(t, false) })
	t.Run("versioned", func(t *testing.T) { t.Parallel(); testAResetWaitsForTheBatchBeingApplied(t, true) })
}

// passed fails unless the version a round was passed is the one wanted:
// none for a round that is not versioned.
func passed(versioned bool, v *store.ProjectionVersion, want int64) error {
	switch {
	case !versioned && v != nil:
		return fmt.Errorf("the round was passed the version %+v, want none", *v)
	case versioned && (v == nil || v.Version != want):
		return fmt.Errorf("the round was passed the version %+v, want %d", v, want)
	}
	return nil
}

func testAResetWaitsForTheBatchBeingApplied(t *testing.T, versioned bool) {
	ctx := t.Context()
	s := built(t)
	if _, err := s.Append(ctx, write("a", 2), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	reset := make(chan error, 1)
	n, _, err := s.Advance(ctx, "ledger", 10, versioned, func(ctx context.Context, tx *sql.Tx, records []store.Record, read *store.ProjectionVersion) ([]store.Statement, error) {
		if err := passed(versioned, read, 1); err != nil {
			return nil, err
		}
		// The projection's row is locked, and nothing is written yet.
		go func() {
			reset <- s.Reset(ctx, "ledger", []string{"ledger"}, resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s))
		}()
		// Until the new tables are in place, or for long enough to tell
		// that they are not put there meanwhile.
		for until := time.Now().Add(1500 * time.Millisecond); time.Now().Before(until); {
			var swapped int
			if err := s.DB().QueryRowContext(ctx, `
				SELECT count(*) FROM information_schema.tables
				WHERE table_schema = DATABASE() AND table_name LIKE 'urdr\\_swapped\\_%'`).Scan(&swapped); err != nil {
				return nil, err
			}
			if swapped > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		// The tables it writes to are still those of the version
		// recorded, which it does not wait to read.
		start := time.Now()
		if v, ok, err := s.ProjectionVersion(ctx, tx, "ledger"); err != nil || !ok || v.Version != 1 || time.Since(start) > time.Second {
			return nil, fmt.Errorf("ProjectionVersion = %+v, %v, %v after %v; want 1 at once", v, ok, err, time.Since(start))
		}
		return nil, fillLedger(1)(ctx, tx, records)
	})
	if err != nil || n != 1 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	if err := <-reset; err != nil {
		t.Fatalf("Reset: %v", err)
	}
	rebuilt(t, s)
	// From the first event, each one once: the ledger's key refuses a
	// second row for a position.
	if n, _, err := s.Advance(ctx, "ledger", 10, versioned, func(ctx context.Context, tx *sql.Tx, records []store.Record, read *store.ProjectionVersion) ([]store.Statement, error) {
		if err := passed(versioned, read, 2); err != nil {
			return nil, err
		}
		return nil, fillLedger(2)(ctx, tx, records)
	}); err != nil || n != 3 {
		t.Fatalf("Advance = %d, %v; want the 3 events again", n, err)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger WHERE generation = 2`); n != 3 {
		t.Fatalf("the ledger has %d rows of the new build, want 3", n)
	}
}

// A rebuild whose session lock was lost while it built (the server
// closed the connection) puts nothing in place: another process may
// have taken the lock.
func TestARebuildThatLostItsLockPutsNothingInPlace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := built(t)
	err := s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
		if err := resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s)(ctx, tx); err != nil {
			return err
		}
		id := lockHolder(t, s, "urdr:rebuild:ledger")
		if id == 0 {
			return errors.New("no session holds the lock of the ledger's rebuilds")
		}
		_, err := s.DB().ExecContext(ctx, `KILL ?`, id)
		return err
	})
	if err == nil {
		t.Fatal("Reset reported no error after its lock was lost")
	}
	asBuilt(t, s)
}

// A rebuild that lost its session lock and gives up drops the database
// it built in, which is its own: not the one in which another process,
// which took the lock meanwhile, is rebuilding the same projection.
func TestARebuildThatLostItsLockLeavesTheNextOnesDatabase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := built(t)
	built, gaveUp := make(chan struct{}), make(chan struct{})
	next := make(chan error, 1)
	err := s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
		if err := resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s)(ctx, tx); err != nil {
			return err
		}
		id := lockHolder(t, s, "urdr:rebuild:ledger")
		if id == 0 {
			return errors.New("no session holds the lock of the ledger's rebuilds")
		}
		if _, err := s.DB().ExecContext(ctx, `KILL ?`, id); err != nil {
			return err
		}
		// Another process takes the lock and builds, until this one has
		// given up.
		go func() {
			next <- s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
				if err := resetLedger(&store.ProjectionVersion{Version: 3, Digest: "three"}, s)(ctx, tx); err != nil {
					return err
				}
				close(built)
				select {
				case <-gaveUp:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		select {
		case <-built:
			return nil
		case err := <-next:
			return fmt.Errorf("the next rebuild ended before it built: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err == nil {
		t.Fatal("Reset reported no error after its lock was lost")
	}
	close(gaveUp)
	if err := <-next; err != nil {
		t.Fatalf("the rebuild that took the lock: %v", err)
	}
	if v, _ := version(t, s); v.Version != 3 {
		t.Fatalf("version = %+v, want 3", v)
	}
	if n := count(t, s, `SELECT count(*) FROM ledger`); n != 0 {
		t.Fatalf("the ledger has %d rows, want the new, empty one", n)
	}
	var name string
	if err := s.DB().QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	prefix := mysql.RebuildPrefix(name)
	if n := count(t, s, `SELECT count(*) FROM information_schema.schemata WHERE LEFT(schema_name, ?) = ?`, len(prefix), prefix); n != 0 {
		t.Fatalf("%d databases beginning with %s left", n, prefix)
	}
}

// rebuildLockName is the SQL naming the session lock of the ledger's
// rebuilds, as the store names it.
const rebuildLockName = `CONCAT('urdr:', SHA2(CONCAT(DATABASE(), ':', 'urdr:rebuild:ledger'), 224))`

// leaveRebuild records, as a rebuild of the ledger does before it puts
// its tables in place, a row of urdr_rebuilds.
func leaveRebuild(t *testing.T, s *mysql.Store, token string) {
	t.Helper()
	if _, err := s.DB().ExecContext(t.Context(), `INSERT INTO urdr_rebuilds (name, token, starts_over, versioned, version, digest) VALUES ('ledger', ?, TRUE, TRUE, 2, 'two')`, token); err != nil {
		t.Fatal(err)
	}
}

// A transaction that waited for the projection's row while a rebuild
// recorded that new tables are to be put in place does not apply events:
// it finds the rebuild's row, although that was committed after its
// statement began. A round that is passed the version (versioned) is
// passed, once the rebuild is resolved, the one the holder of the row
// committed.
func TestAdvanceFindsTheRebuildRecordedWhileItWaited(t *testing.T) {
	t.Parallel()
	t.Run("versionless", func(t *testing.T) { t.Parallel(); testAdvanceFindsTheRebuildRecordedWhileItWaited(t, false) })
	t.Run("versioned", func(t *testing.T) { t.Parallel(); testAdvanceFindsTheRebuildRecordedWhileItWaited(t, true) })
}

func testAdvanceFindsTheRebuildRecordedWhileItWaited(t *testing.T, versioned bool) {
	ctx := t.Context()
	s := built(t)
	if _, err := s.Append(ctx, write("a", 2), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	holder, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	var seq int64
	if err := holder.QueryRowContext(ctx, `SELECT seq FROM urdr_projections WHERE name = 'ledger' FOR UPDATE`).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	type advanced struct {
		n         int
		rebuilds  int
		err, aerr error
	}
	done := make(chan advanced, 1)
	go func() {
		var a advanced
		a.rebuilds = -1
		a.n, _, a.err = s.Advance(ctx, "ledger", 10, versioned, func(ctx context.Context, tx *sql.Tx, records []store.Record, read *store.ProjectionVersion) ([]store.Statement, error) {
			a.aerr = s.DB().QueryRowContext(ctx, `SELECT count(*) FROM urdr_rebuilds`).Scan(&a.rebuilds)
			if err := passed(versioned, read, 3); err != nil {
				return nil, err
			}
			return nil, fillLedger(1)(ctx, tx, records)
		})
		done <- a
	}()
	for deadline := time.Now().Add(20 * time.Second); count(t, s, `
		SELECT count(*) FROM information_schema.processlist
		WHERE db = DATABASE() AND id <> CONNECTION_ID() AND info LIKE '%urdr_projections%FOR UPDATE%'`) == 0; {
		if time.Now().After(deadline) {
			t.Fatal("Advance did not wait for the projection's row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The statement has begun, and waits.
	time.Sleep(300 * time.Millisecond)
	// The rebuild records its row, and then waits for the holders of the
	// projection's row, behind the transaction that is waiting already.
	leaveRebuild(t, s, "eeee")
	// The holder of the row records another version of the tables, as a
	// rebuild's transaction does.
	if err := s.SetProjectionVersion(ctx, holder, "ledger", store.ProjectionVersion{Version: 3, Digest: "three"}); err != nil {
		t.Fatal(err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	// The row's rebuild put nothing in place, so the projection goes on
	// once the row is gone, and not before.
	a := <-done
	if a.err != nil || a.aerr != nil || a.n != 1 {
		t.Fatalf("Advance = %d, %v, %v", a.n, a.err, a.aerr)
	}
	if a.rebuilds != 0 {
		t.Fatalf("Advance applied an event with %d rows of urdr_rebuilds: it did not find the one recorded while it waited", a.rebuilds)
	}
}

// Retry waits while the projection's new tables wait to be put in
// place, as Advance does: it finishes what a rebuild whose process
// stopped left, and waits for one in progress.
func TestRetryWaitsForARebuild(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := built(t)
	for position := range uint64(2) {
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(s.Skip(ctx, tx, "ledger", position+1, "failed"), tx.Commit()); err != nil {
			t.Fatal(err)
		}
	}
	var applied atomic.Int32
	apply := func(context.Context, *sql.Tx, store.Record) error {
		applied.Add(1)
		return nil
	}

	// Left by a process that stopped before it put the tables in place.
	leaveRebuild(t, s, "aaaa")
	if err := s.Retry(ctx, "ledger", 1, apply); err != nil || applied.Load() != 1 {
		t.Fatalf("Retry = %v, having applied %d events; want the event applied once what the rebuild left is finished", err, applied.Load())
	}
	asBuilt(t, s)

	// In progress: another session holds the lock of the rebuilds.
	rebuild, err := s.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = rebuild.Raw(func(any) error { return driver.ErrInvalidConn })
		_ = rebuild.Close()
	}()
	var locked int
	if err := rebuild.QueryRowContext(ctx, `SELECT GET_LOCK(`+rebuildLockName+`, 0)`).Scan(&locked); err != nil || locked != 1 {
		t.Fatalf("GET_LOCK = %d, %v", locked, err)
	}
	leaveRebuild(t, s, "bbbb")
	done := make(chan error, 1)
	go func() { done <- s.Retry(ctx, "ledger", 2, apply) }()
	select {
	case err := <-done:
		t.Fatalf("Retry = %v while the rebuild was in progress, having applied %d events", err, applied.Load())
	case <-time.After(500 * time.Millisecond):
	}
	// The rebuild gives up.
	if _, err := rebuild.ExecContext(ctx, `DELETE FROM urdr_rebuilds WHERE name = 'ledger'`); err != nil {
		t.Fatal(err)
	}
	if err := rebuild.QueryRowContext(ctx, `SELECT RELEASE_LOCK(`+rebuildLockName+`)`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || applied.Load() != 2 {
		t.Fatalf("Retry = %v, having applied %d events; want the event applied after the rebuild", err, applied.Load())
	}
}

// losingConn loses the server's answer to the COMMIT of the transaction
// that deleted a row of urdr_rebuilds, once armed: the transaction is
// committed, and its connection fails.
type losingConn struct {
	net.Conn
	armed   *atomic.Bool
	deleted bool
}

func (c *losingConn) Write(b []byte) (int, error) {
	switch {
	case !c.armed.Load():
	case bytes.Contains(b, []byte("DELETE FROM urdr_rebuilds")):
		c.deleted = true
	case c.deleted && bytes.Contains(b, []byte("COMMIT")):
		n, err := c.Conn.Write(b)
		if err != nil {
			return n, err
		}
		// Until the server has answered.
		_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
		_, _ = c.Read(make([]byte, 64))
		c.armed.Store(false)
		_ = c.Close()
		return n, nil
	}
	return c.Conn.Write(b)
}

// A rebuild whose last transaction committed without its answer getting
// back did put its tables in place, and says so: it finds its row gone
// and the mark of its swap there, which it removes.
func TestARebuildWhoseLastAnswerWasLostIsDone(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg, err := driver.ParseDSN(mysqltest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	var armed atomic.Bool
	via, name := cfg.Net, "losing-"+hex.EncodeToString(b)
	driver.RegisterDialContext(name, func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, via, addr)
		if err != nil {
			return nil, err
		}
		return &losingConn{Conn: conn, armed: &armed}, nil
	})
	t.Cleanup(func() { driver.DeregisterDialContext(name) })
	cfg.Net = name
	s := mysqltest.OpenDSN(t, cfg.FormatDSN())
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	for i := range uint64(2) {
		if _, err := s.Append(ctx, write("a", i), store.Inline{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Reset(ctx, "ledger", []string{"ledger"}, resetLedger(&store.ProjectionVersion{Version: 1, Digest: "one"}, s)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Advance(ctx, "ledger", 10, false, versionless(fillLedger(1))); err != nil || n != 2 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	err = s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
		armed.Store(true)
		return resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s)(ctx, tx)
	})
	if armed.Load() {
		t.Fatal("no answer was lost")
	}
	if err != nil {
		t.Fatalf("Reset = %v, with its tables in place", err)
	}
	rebuilt(t, s)
	if n := count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'urdr\_swapped\_%'`); n != 0 {
		t.Fatalf("%d marks left", n)
	}
}

// Migrate removes the mark a finished rebuild could not remove, and
// leaves the one whose rebuild is not finished.
func TestMigrateRemovesTheMarksOfFinishedRebuilds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := built(t)
	marks := func() int {
		return count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'urdr\_swapped\_%'`)
	}
	for _, token := range []string{"cccc", "dddd"} {
		if _, err := s.DB().ExecContext(ctx, "CREATE TABLE urdr_swapped_"+token+" (id INT PRIMARY KEY)"); err != nil {
			t.Fatal(err)
		}
	}
	leaveRebuild(t, s, "dddd")
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'urdr_swapped_dddd'`); n != 1 || marks() != 1 {
		t.Fatalf("%d marks left, %d of them the unfinished rebuild's; want that one alone", marks(), n)
	}
	// The rebuild is finished by the next process to look, by its mark.
	if v, _ := version(t, s); v.Version != 2 {
		t.Fatalf("version = %+v, want the one the tables came with", v)
	}
	if n := marks() + count(t, s, `SELECT count(*) FROM urdr_rebuilds`); n != 0 {
		t.Fatalf("%d rows and marks left", n)
	}
}

// The connection that holds a rebuild's session lock is kept in use
// while the tables are built, so that a server or a proxy that closes
// idle connections does not release the lock.
func TestARebuildKeepsItsLockWhileItBuilds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg, err := driver.ParseDSN(mysqltest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	// The server closes a connection idle for 4 seconds.
	cfg.Params = map[string]string{"wait_timeout": "4"}
	s := mysqltest.OpenDSN(t, cfg.FormatDSN())
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, write("a", 0), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	err = s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
		if err := resetLedger(&store.ProjectionVersion{Version: 2, Digest: "two"}, s)(ctx, tx); err != nil {
			return err
		}
		// A build that takes longer than that, on a connection in use.
		for until := time.Now().Add(6 * time.Second); time.Now().Before(until); {
			if _, err := tx.ExecContext(ctx, `SELECT 1`); err != nil {
				return err
			}
			time.Sleep(200 * time.Millisecond)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Reset: %v", err)
	}
	rebuilt(t, s)
}

// mysqltest drops, with a test's database, the databases its
// projections were rebuilt in and that a rebuild left.
func TestTheRebuildDatabasesGoWithTheTests(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	other := mysqltest.Open(t)
	var prefix string
	t.Run("test", func(t *testing.T) {
		s := migrated(t)
		var name, shadow string
		if err := s.DB().QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&name); err != nil {
			t.Fatal(err)
		}
		prefix = mysql.RebuildPrefix(name)
		// A rebuild whose process stops leaves its database: as if this
		// one's had, by another of the same name.
		err := s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
			if err := tx.QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&shadow); err != nil {
				return err
			}
			return resetLedger(nil, s)(ctx, tx)
		})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(shadow, prefix) {
			t.Fatalf("the ledger was rebuilt in %s, which does not begin with %s", shadow, prefix)
		}
		if _, err := s.DB().ExecContext(ctx, "CREATE DATABASE `"+shadow+"`"); err != nil {
			t.Fatal(err)
		}
	})
	if prefix == "" {
		t.Fatal("the test did not run")
	}
	if n := count(t, other, `SELECT count(*) FROM information_schema.schemata WHERE LEFT(schema_name, ?) = ?`, len(prefix), prefix); n != 0 {
		t.Fatalf("%d databases beginning with %s left after the test", n, prefix)
	}
}

// handlerReads is how many rows the session has read through its
// tables' indexes.
func handlerReads(t *testing.T, conn *sql.Conn) int64 {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), `SHOW SESSION STATUS LIKE 'Handler_read%'`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var total int64
	for rows.Next() {
		var name string
		var n int64
		if err := rows.Scan(&name, &n); err != nil {
			t.Fatal(err)
		}
		total += n
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return total
}

// Streams reads a row or two for each stream it lists, not the streams'
// events.
func TestStreamsDoesNotReadTheEvents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	ids := []string{"a", "b", "c", "d"}
	for _, id := range ids {
		a := write(id, 0)
		for range 199 {
			a.Writes[0].Events = append(a.Writes[0].Events, a.Writes[0].Events[0])
		}
		if _, err := s.Append(ctx, a, store.Inline{}); err != nil {
			t.Fatal(err)
		}
	}
	// The statistics of a table just filled are those of an empty one.
	if _, err := s.DB().ExecContext(ctx, `ANALYZE TABLE urdr_events`); err != nil {
		t.Fatal(err)
	}
	// One connection, so that the store's statements are counted in the
	// session asked.
	s.DB().SetMaxOpenConns(1)
	read := func() int64 {
		conn, err := s.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		return handlerReads(t, conn)
	}
	before := read()
	streams, err := s.Streams(ctx, store.StreamFilter{Type: "account", Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	reads := read() - before
	if len(streams) != 3 || streams[0].Stream.ID != "a" || streams[2].Stream.ID != "c" || streams[1].Version != 200 {
		t.Fatalf("Streams = %+v, want the first three at version 200", streams)
	}
	if reads > 50 {
		t.Fatalf("Streams read %d rows for 3 streams of 200 events", reads)
	}
}

// IsTransient is true of the database failing for a while, and of
// nothing it refuses or a handler fails with by itself.
func TestIsTransientIsTheDatabasesFailuresOnly(t *testing.T) {
	t.Parallel()
	s := mysqltest.Open(t)
	for _, c := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("writing: %w", &driver.MySQLError{Number: 1213}), true}, // deadlock
		{&driver.MySQLError{Number: 1205}, true},                            // lock wait timeout
		{&driver.MySQLError{Number: 1040}, true},                            // too many connections
		{&driver.MySQLError{Number: 1053}, true},                            // the server is shutting down
		{fmt.Errorf("reading: %w", driver.ErrInvalidConn), true},
		{sqldriver.ErrBadConn, true},
		{&driver.MySQLError{Number: 1062}, false}, // a duplicate key
		{&driver.MySQLError{Number: 1064}, false}, // a statement the server does not parse
		{&driver.MySQLError{Number: 1146}, false}, // no such table
		{sql.ErrNoRows, false},
		{sql.ErrTxDone, false},
		{errors.New("a handler's own failure"), false},
	} {
		if got := s.IsTransient(c.err); got != c.want {
			t.Errorf("IsTransient(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// The errors the server and the driver give for a deadlock and for a
// session that was killed are transient, and what the server refuses is
// not.
func TestTheServersFailuresAreTransient(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	db := s.DB()
	if _, err := db.ExecContext(ctx, `CREATE TABLE pair (id INT PRIMARY KEY, n INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pair (id, n) VALUES (1, 0), (2, 0)`); err != nil {
		t.Fatal(err)
	}

	// Two transactions each wait for the row the other has written: the
	// server makes one of them fail.
	a, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Rollback() }()
	b, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Rollback() }()
	if _, err := a.ExecContext(ctx, `UPDATE pair SET n = 1 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ExecContext(ctx, `UPDATE pair SET n = 2 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := a.ExecContext(ctx, `UPDATE pair SET n = 1 WHERE id = 2`)
		waiting <- err
	}()
	_, second := b.ExecContext(ctx, `UPDATE pair SET n = 2 WHERE id = 1`)
	first := <-waiting
	deadlock := errors.Join(first, second)
	if (first == nil) == (second == nil) {
		t.Fatalf("the two transactions ended with %v and %v, want one of them refused for the deadlock", first, second)
	}
	if !s.IsTransient(deadlock) {
		t.Errorf("IsTransient(%v) = false for a deadlock", deadlock)
	}
	_, _ = a.Rollback(), b.Rollback()

	// A session killed while its transaction is open.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var id int64
	if err := conn.QueryRowContext(ctx, `SELECT CONNECTION_ID()`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `KILL ?`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pair SET n = 3 WHERE id = 1`); err == nil || !s.IsTransient(err) {
		t.Errorf("a statement on a killed session failed with %v, want a transient error", err)
	}

	// What the server refuses.
	_, err = db.ExecContext(ctx, `INSERT INTO pair (id, n) VALUES (1, 0)`)
	if err == nil || s.IsTransient(err) || !s.IsUniqueViolation(err) {
		t.Errorf("a duplicate key failed with %v (transient: %v), want a unique violation that is not transient", err, s.IsTransient(err))
	}
	if _, err := db.ExecContext(ctx, `SELECT * FROM no_such_table`); err == nil || s.IsTransient(err) {
		t.Errorf("a statement on no table failed with %v, want an error that is not transient", err)
	}
}

// An append whose connection is cut in the middle of its transaction (the
// server killed the session, as when it restarts or the network drops)
// fails with a transient error and stores nothing, and the store appends
// on another connection afterwards.
func TestAnAppendWhoseConnectionIsKilledStoresNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := migrated(t)
	if _, err := s.DB().ExecContext(ctx, `CREATE TABLE inline_rows (position BIGINT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	// The events are written, and the inline projection's row: the
	// session is killed before the transaction commits.
	killed := false
	_, err := s.Append(ctx, write("a", 0), store.Inline{Tx: func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO inline_rows (position) VALUES (?)`, records[0].Position); err != nil {
			return err
		}
		var id int64
		if err := tx.QueryRowContext(ctx, `SELECT CONNECTION_ID()`).Scan(&id); err != nil {
			return err
		}
		if _, err := s.DB().ExecContext(ctx, `KILL ?`, id); err != nil {
			return err
		}
		killed = true
		return nil
	}})
	if !killed {
		t.Fatalf("the append's session was not killed: %v", err)
	}
	if err == nil || !s.IsTransient(err) {
		t.Fatalf("Append on a killed session = %v, want a transient error", err)
	}
	if events, rows := count(t, s, `SELECT count(*) FROM urdr_events`), count(t, s, `SELECT count(*) FROM inline_rows`); events != 0 || rows != 0 {
		t.Fatalf("%d events and %d rows of the inline projection are stored, want none", events, rows)
	}
	// The same append again, as a command run again makes it.
	records, err := s.Append(ctx, write("a", 0), store.Inline{Tx: func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO inline_rows (position) VALUES (?)`, records[0].Position)
		return err
	}})
	if err != nil || len(records) != 1 || records[0].Version != 1 {
		t.Fatalf("Append afterwards = %v, %v; want the stream's first event", records, err)
	}
	if events, rows := count(t, s, `SELECT count(*) FROM urdr_events`), count(t, s, `SELECT count(*) FROM inline_rows`); events != 1 || rows != 1 {
		t.Errorf("%d events and %d rows of the inline projection are stored, want one of each", events, rows)
	}
	eventually := time.Now().Add(20 * time.Second)
	for {
		read, _, err := s.ReadAfter(ctx, 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(read) == 1 && read[0].Position == records[0].Position {
			break
		}
		if time.Now().After(eventually) {
			t.Fatalf("the log has %v, want the one event", read)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
