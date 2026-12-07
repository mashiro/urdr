// Package sqlite is urdr's SQLite adapter, for an application that runs as
// one process with its database in a file: no server to run, and the
// application's tables in the same file. It uses modernc.org/sqlite, which
// needs no cgo.
//
// Every transaction begins IMMEDIATE, so write transactions do not overlap:
// events are stored, and read, in the order of their positions. Changes are
// announced within the process; changes another process makes to the file
// are noticed by polling, so one process per file is the intended use.
package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
	sqlite3 "modernc.org/sqlite"
	sqlite3lib "modernc.org/sqlite/lib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/sqlmigration"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

//go:embed schema.sql
var schema string

// Store stores urdr's events in a SQLite database.
type Store struct {
	db    *sql.DB
	stmts stmts

	mu        sync.Mutex
	listeners map[*listener]struct{}
	// locks are the reactors' locks in this process (React), each a
	// channel holding one token while taken.
	locks map[string]chan struct{}
	// savepoints numbers the savepoints of nested transactions.
	savepoints atomic.Int64
	// tracer starts the store's spans (Trace).
	tracer *tracing.Tracer
}

var _ store.Store = (*Store)(nil)

// Option configures Open.
type Option func(*options)

type options struct {
	existing bool
	driver   func(driver.Driver) driver.Driver
}

// WithExisting makes Open open the file only if it exists: a connection
// fails rather than create it.
func WithExisting() Option {
	return func(o *options) { o.existing = true }
}

// WithDriver makes Open open the database with the driver that wrap
// returns for SQLite's (modernc.org/sqlite's), which it calls for its
// connections: a wrapper that instruments a database/sql driver (such as
// github.com/XSAM/otelsql's WrapDriver) then reports the statements of
// urdr and of the application, each under the span it runs in. A wrapper
// that reports a statement with no span around it as well makes a trace
// of every check the store runs while idle: give otelsql a SpanFilter
// (docs/API.md §9).
func WithDriver(wrap func(driver.Driver) driver.Driver) Option {
	return func(o *options) { o.driver = wrap }
}

// Open opens (or creates) the SQLite database in the file, in WAL mode and
// waiting for locks rather than failing.
func Open(path string, opts ...Option) (*Store, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "busy_timeout(10000)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Set("_txlock", "immediate")
	if o.existing {
		q.Set("mode", "rw")
	}
	dsn := fileURI(path) + "?" + q.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	if o.driver != nil {
		// The driver database/sql has under SQLite's name, wrapped.
		wrapped := o.driver(db.Driver())
		if err := db.Close(); err != nil {
			return nil, err
		}
		db = sql.OpenDB(connector{dsn: dsn, driver: wrapped})
	}
	return &Store{db: db, stmts: stmts{db: db, m: map[string]*sql.Stmt{}}, listeners: map[*listener]struct{}{}, locks: map[string]chan struct{}{},
		tracer: &tracing.Tracer{}}, nil
}

// connector opens the connections of a wrapped driver (WithDriver).
type connector struct {
	dsn    string
	driver driver.Driver
}

func (c connector) Connect(context.Context) (driver.Conn, error) { return c.driver.Open(c.dsn) }
func (c connector) Driver() driver.Driver                        { return c.driver }

// Trace implements store.Store. The store's spans are the parents of
// the statements they run, which a driver that reports them (WithDriver)
// reports under them.
func (s *Store) Trace(tp trace.TracerProvider) {
	s.tracer.Use(tp)
}

// fileURI is the SQLite URI of the file at path: what SQLite would read
// as the end of the path or an escape is escaped.
func fileURI(path string) string {
	return "file:" + strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(path)
}

// DB is the database, for the application's queries and migrations. Its
// transactions begin IMMEDIATE too.
func (s *Store) DB() *sql.DB {
	return s.db
}

// InTransaction implements store.Store: whether ctx carries a
// transaction of the store's, which a call joins.
func (s *Store) InTransaction(ctx context.Context) bool {
	return s.stateFrom(ctx) != nil
}

// Close closes the database.
func (s *Store) Close() error {
	s.stmts.close()
	return s.db.Close()
}

// now is the time stored for "now", in Unix microseconds.
func now() int64 { return time.Now().UnixMicro() }

func micros(t time.Time) int64 { return t.UnixMicro() }

func fromMicros(us int64) time.Time { return time.UnixMicro(us) }

// Migrate implements store.Store.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		var oldOutcomes bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('urdr_commands') WHERE name = 'code')`).Scan(&oldOutcomes); err != nil {
			return err
		}
		if oldOutcomes {
			if err := sqlmigration.Rejections(ctx, tx, "BLOB"); err != nil {
				return err
			}
		}
		var timers bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('urdr_schedule') WHERE name = 'timer')`).Scan(&timers); err != nil {
			return err
		}
		if !timers {
			if _, err := tx.ExecContext(ctx, `ALTER TABLE urdr_schedule ADD COLUMN timer TEXT`); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS urdr_schedule_timer ON urdr_schedule (timer)`); err != nil {
			return err
		}
		if also == nil {
			return nil
		}
		return also(ctx, tx)
	})
}

// recordColumns are the columns scanRecord reads, in its order.
const recordColumns = `position, stream_type, stream_id, version, recorded_at, data, event, trace_context,
	command, run_id, caused_by, correlation_id, actor`

func scanRecord(rows interface{ Scan(...any) error }, r *store.Record) error {
	sc := newRecordScanner()
	err := sc.scan(rows)
	*r = sc.rec
	return err
}

// recordScanner scans rows of recordColumns into one record. Made once for
// the rows of a query, it hands Scan the same pointers for each row rather
// than new ones that escape to the heap, and reads the integers as int64s,
// which database/sql would otherwise convert to uint64 through a string.
type recordScanner struct {
	rec                             store.Record
	position, version, at, causedBy int64
	args                            []any
}

func newRecordScanner() *recordScanner {
	sc := &recordScanner{}
	r, m := &sc.rec, &sc.rec.Metadata
	sc.args = []any{&sc.position, &r.Stream.Type, &r.Stream.ID, &sc.version, &sc.at, &r.Data, &r.Case,
		&r.TraceContext, &m.Command, &m.RunID, &sc.causedBy, &m.CorrelationID, &m.Actor}
	return sc
}

// scan reads the row into the scanner's record.
func (sc *recordScanner) scan(rows interface{ Scan(...any) error }) error {
	if err := rows.Scan(sc.args...); err != nil {
		return err
	}
	sc.rec.Position, sc.rec.Version, sc.rec.Metadata.CausedBy = uint64(sc.position), uint64(sc.version), uint64(sc.causedBy)
	sc.rec.RecordedAt = fromMicros(sc.at)
	return nil
}

// querier runs statements: the store's database or a transaction, prepared
// (Store.on).
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// queryRecords reads the records a query selects: up to limit of them, or
// all of them when limit is 0 or less.
func queryRecords(ctx context.Context, q querier, limit int, query string, args ...any) ([]store.Record, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	sc := newRecordScanner()
	for (limit <= 0 || len(records) < limit) && rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, err
		}
		records = append(records, sc.rec)
	}
	return records, rows.Err()
}

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isConstraint(err, "")
}

// IsTransient implements store.Store: the database is busy or locked.
func (s *Store) IsTransient(err error) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	switch se.Code() & 0xff {
	case sqlite3lib.SQLITE_BUSY, sqlite3lib.SQLITE_LOCKED:
		return true
	}
	return false
}

// isConstraint reports whether err is a unique or primary key violation, on
// a column whose "table.column" name starts with on unless it is empty.
func isConstraint(err error, on string) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	if se.Code() != sqlite3lib.SQLITE_CONSTRAINT_UNIQUE && se.Code() != sqlite3lib.SQLITE_CONSTRAINT_PRIMARYKEY {
		return false
	}
	return on == "" || strings.Contains(se.Error(), "failed: "+on)
}

// txState is the transaction a call runs in, passed on in its context: a
// reaction's commands, run with the reaction's context, join its
// transaction rather than wait for it to end, since SQLite has one writer
// at a time.
type txState struct {
	// store is the store whose transaction it is: another store's
	// transaction in a context is not this one's.
	store *Store
	tx    *sql.Tx
	// notices are announced once the transaction commits.
	notices []coord.Notice
}

type txKey struct{}

func (s *Store) stateFrom(ctx context.Context) *txState {
	st, _ := ctx.Value(txKey{}).(*txState)
	if st == nil || st.store != s {
		return nil
	}
	return st
}

// reader returns what to read with: the transaction in ctx, which may hold
// writes not yet committed, or the database. The transaction's reads are
// not prepared: an application may read through it from several
// goroutines at once, and a prepared statement is one cursor on its
// connection.
func (s *Store) reader(ctx context.Context) querier {
	if st := s.stateFrom(ctx); st != nil {
		return st.tx
	}
	return s.on(nil)
}

// inTx runs fn in a transaction, or in a savepoint of the transaction in
// ctx, and passes fn a context carrying it.
func (s *Store) inTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	if st := s.stateFrom(ctx); st != nil {
		name := "urdr_" + strconv.FormatInt(s.savepoints.Add(1), 10)
		if _, err := st.tx.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
			return err
		}
		if err := fn(ctx, st.tx); err != nil {
			_, _ = st.tx.ExecContext(ctx, "ROLLBACK TO "+name)
			_, _ = st.tx.ExecContext(ctx, "RELEASE "+name)
			return err
		}
		_, err := st.tx.ExecContext(ctx, "RELEASE "+name)
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st := &txState{store: s, tx: tx}
	// Rolled back when fn fails or panics: application code runs in it
	// (projections, ExecuteWith), and the transaction holds the write lock.
	done := false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
	}()
	if err := fn(context.WithValue(ctx, txKey{}, st), tx); err != nil {
		return err
	}
	done = true
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, n := range st.notices {
		s.broadcast(n)
	}
	return nil
}
