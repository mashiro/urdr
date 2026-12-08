// Package postgres is urdr's PostgreSQL adapter, on a pgx pool: it listens
// for notifications on a pgx connection, and gives projections and queries a
// database/sql view of the same pool.
package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/sqlmigration"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

//go:embed schema.sql
var schema string

// channel is the LISTEN/NOTIFY channel; its payloads say what changed, as
// coord.Notice's String names it.
const channel = "urdr"

// Store stores urdr's events in PostgreSQL.
type Store struct {
	pool    *pgxpool.Pool
	db      *sql.DB
	notices notices
	// sender publishes to the store's Signal: NOTIFY (notifier), or the
	// one it was given. notifies is whether it is NOTIFY.
	sender   *relay.Sender
	notifies bool
	// local are the store's Listen calls running, which its own
	// transactions tell of their changes as they commit, without waiting
	// for the Signal.
	local localListeners
	// leaser asks the Leases the store was given; nil without them.
	leaser *relay.Leaser
	// tracer starts the store's spans (Trace).
	tracer *tracing.Tracer
	// positions are the positions reserved for the events Append appends.
	positions positions
	// notReadCommitted is set once an append found that the sessions'
	// transactions are not READ COMMITTED by default, so that appends no
	// longer go in a pipeline's implicit transaction.
	notReadCommitted atomic.Bool
	// simpleProtocol is whether the pool's connections use pgx's simple
	// protocol (checked once in New, avoiding conn.Config()'s copy per call).
	simpleProtocol bool
	// prepared tracks which fixed urdr statements and inline SQL strings
	// have been explicitly prepared on each *pgx.Conn, so pgx keeps them
	// in c.preparedStatements and never invalidates them on batch errors.
	prepared      sync.Map // *pgx.Conn -> *connPrepared
	preparedCount atomic.Int32
}

type connPrepared struct {
	bits   atomic.Uint32
	mu     sync.RWMutex
	inline map[string]struct{}
}

const (
	prepAppend uint32 = 1 << iota
	prepAppendOne
	prepAppendOneKey
	prepSetFollower
)

// maxPreparedInline caps explicitly prepared inline SQL statements per
// connection so dynamic SQL cannot grow memory without bound.
const maxPreparedInline = 64

func (s *Store) connPrepared(conn *pgx.Conn) *connPrepared {
	if v, ok := s.prepared.Load(conn); ok {
		return v.(*connPrepared)
	}
	cp := &connPrepared{}
	if actual, loaded := s.prepared.LoadOrStore(conn, cp); loaded {
		return actual.(*connPrepared)
	}
	if s.preparedCount.Add(1) > 256 {
		var removed int32
		s.prepared.Range(func(k, _ any) bool {
			if c := k.(*pgx.Conn); c.IsClosed() {
				if _, existed := s.prepared.LoadAndDelete(c); existed {
					removed++
				}
			}
			return true
		})
		s.preparedCount.Add(-removed)
	}
	return cp
}

// ensurePrepared explicitly prepares sql (keyed by sql) once per pgx
// connection, unless the connection uses the simple protocol. Explicit
// prepared statements stay in pgx's preparedStatements map and are not
// invalidated when a batch fails (e.g. duplicate command or version conflict).
func (s *Store) ensurePrepared(ctx context.Context, conn *pgx.Conn, bit uint32, sql string) error {
	if s.simpleProtocol {
		return nil
	}
	cp := s.connPrepared(conn)
	if cp.bits.Load()&bit != 0 {
		return nil
	}
	if _, err := conn.Prepare(ctx, sql, sql); err != nil {
		return err
	}
	cp.bits.Or(bit)
	return nil
}

// ensurePreparedInline explicitly prepares a fixed inline projection SQL
// statement once per connection (up to maxPreparedInline statements), so
// version conflicts and duplicate commands do not invalidate it in pgx's
// statement cache and force a DEALLOCATE+Parse round trip on the next append.
// Errors are ignored here so SendBatch reports them with the same ordering
// and wrapping as an uncached statement.
func (s *Store) ensurePreparedInline(ctx context.Context, conn *pgx.Conn, sql string) {
	if s.simpleProtocol {
		return
	}
	cp := s.connPrepared(conn)
	cp.mu.RLock()
	_, ok := cp.inline[sql]
	full := len(cp.inline) >= maxPreparedInline
	cp.mu.RUnlock()
	if ok || full {
		return
	}
	if _, err := conn.Prepare(ctx, sql, sql); err != nil {
		return
	}
	cp.mu.Lock()
	if cp.inline == nil {
		cp.inline = make(map[string]struct{}, 8)
	}
	if len(cp.inline) < maxPreparedInline {
		cp.inline[sql] = struct{}{}
	}
	cp.mu.Unlock()
}

var _ store.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithSignal makes the store announce its changes through the signal,
// and learn of the other processes' from it, in place of NOTIFY and
// LISTEN: the store then keeps no connection listening, and its
// transactions' commits are not followed by a NOTIFY, which PostgreSQL
// commits one at a time for the whole server. Listen goes on checking
// every second whether a transaction ended, so a signal that loses
// notices, or fails, only delays what they tell. A change made in a
// transaction that is not the store's (Skip, ChangeTimer and the like in
// a transaction of the caller's own) is found by that check.
func WithSignal(signal coord.Signal) Option {
	return func(s *Store) { s.sender, s.notifies = &relay.Sender{Signal: signal}, false }
}

// WithLeases makes the store take the lease a reactor holds while it
// reacts from leases in place of an advisory lock of a database session,
// so that reacting needs no connection that stays the same session.
// Leases only save work here: positions are recorded compare-and-set, so
// two processes that both hold a reactor's lease react twice and record
// once. While leases fails, or gives no answer within a second, the
// store takes the advisory locks.
// Projections, rebuilds and Migrate keep their locks, which are their
// transactions' own.
func WithLeases(leases coord.Leases) Option {
	return func(s *Store) { s.leaser = &relay.Leaser{Leases: leases} }
}

// New returns a Store on the database.
func New(pool *pgxpool.Pool, opts ...Option) *Store {
	s := &Store{
		pool:           pool,
		db:             stdlib.OpenDBFromPool(pool),
		notices:        newNotices(),
		tracer:         &tracing.Tracer{},
		simpleProtocol: pool.Config().ConnConfig.DefaultQueryExecMode == pgx.QueryExecModeSimpleProtocol,
	}
	// NOTIFY waits for a connection of the pool, as any statement does.
	// The store's own notifications come back to it through LISTEN:
	// their payloads name the store, so that it does not hear twice what
	// it already told its listeners.
	token := rand.Text()
	s.local.token = token
	s.sender, s.notifies = &relay.Sender{Signal: notifier{pool: pool, token: token}, Timeout: 10 * time.Second}, true
	for _, opt := range opts {
		opt(s)
	}
	s.sender.Tracer = s.tracer
	s.sender.Interval = notifyInterval
	if s.leaser != nil {
		s.leaser.Tracer = s.tracer
	}
	return s
}

// Trace implements store.Store. The store's spans are the parents of
// the statements they run, which the pool's tracer (otelpgx, say)
// reports under them.
func (s *Store) Trace(tp trace.TracerProvider) {
	s.tracer.Use(tp)
}

// DB is a database/sql view of the store's pool, for the application's
// queries and migrations.
func (s *Store) DB() *sql.DB {
	return s.db
}

// InTransaction implements store.Store: false, since every call runs in
// a transaction of its own.
func (s *Store) InTransaction(context.Context) bool { return false }

// Migrate implements store.Store.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Concurrent CREATE ... IF NOT EXISTS can still collide.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('urdr:migrate', 0))`); err != nil {
			return err
		}
		if err := migrateSchema(ctx, tx); err != nil {
			return err
		}
		if err := checkTxIDs(ctx, tx); err != nil {
			return err
		}
		var oldOutcomes bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'urdr_commands' AND column_name = 'code')`).Scan(&oldOutcomes); err != nil {
			return err
		}
		if oldOutcomes {
			if err := sqlmigration.Rejections(ctx, tx, "bytea"); err != nil {
				return err
			}
		}
		if also == nil {
			return nil
		}
		return also(ctx, tx)
	})
}

// schemaDigest identifies schema.sql, recorded in urdr_schema once it is
// in place.
var schemaDigest = func() string {
	sum := sha256.Sum256([]byte(schema))
	return hex.EncodeToString(sum[:])
}()

// migrateSchema runs schema.sql unless the database recorded it already.
// Running it again would take locks that its statements take even when
// there is nothing to change (ALTER TABLE an exclusive one, CREATE INDEX
// one that conflicts with writing), which deadlock with the commands,
// timers and followers of the processes running meanwhile, as when one
// process of several restarts.
func migrateSchema(ctx context.Context, tx *sql.Tx) error {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('urdr_schema') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if exists {
		var current bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_schema WHERE digest = $1)`, schemaDigest).Scan(&current); err != nil || current {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_schema`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_schema (digest) VALUES ($1)`, schemaDigest)
	return err
}

// ErrTxIDsBehind is returned by Migrate when the database's transaction ids
// have not reached the ones its events and positions recorded, as after a
// logical dump (pg_dump) was restored into another cluster: readers order
// events by transaction id, so they would never read the events appended
// from then on. Restore a physical backup instead, or move the cluster's
// transaction id epoch past the recorded ones (pg_resetwal --epoch) before
// the application starts.
var ErrTxIDsBehind = errors.New("postgres: the database's transaction ids are behind the ones its events recorded")

// checkTxIDs returns ErrTxIDsBehind when an event, a deleted event's place
// or a position recorded a transaction id that the database has not
// reached: every committed one this statement sees is below its
// snapshot's xmax.
func checkTxIDs(ctx context.Context, tx *sql.Tx) error {
	var latest sql.NullString
	var behind bool
	err := tx.QueryRowContext(ctx, `
		SELECT latest::text, coalesce(latest >= pg_snapshot_xmax(pg_current_snapshot()), false) FROM (SELECT greatest(
			(SELECT tx_id FROM urdr_events ORDER BY tx_id DESC LIMIT 1),
			(SELECT tx_id FROM urdr_gone ORDER BY tx_id DESC LIMIT 1),
			(SELECT tx_id FROM urdr_projections ORDER BY tx_id DESC LIMIT 1)) AS latest) l`).Scan(&latest, &behind)
	if err != nil || !behind {
		return err
	}
	return fmt.Errorf("%w (%s is recorded): see Backing up and restoring in urdr's docs/OPERATIONS.md", ErrTxIDsBehind, latest.String)
}

// recordColumns are the columns scanRecord reads, in its order.
const recordColumns = `position, stream_type, stream_id, version, recorded_at, data, event, trace_context,
	command, run_id, caused_by, correlation_id, actor`

// scanRecord reads a row of recordColumns.
func scanRecord(rows interface{ Scan(...any) error }, r *store.Record) error {
	sc := newRecordScanner()
	err := sc.scan(rows)
	*r = sc.rec
	return err
}

// recordScanner scans rows of recordColumns, after any columns in before,
// into one record. Made once for the rows of a query, it hands Scan the
// same pointers for each row rather than new ones that escape to the heap,
// and reads the integers as int64s, which database/sql would otherwise
// convert to uint64 through a string.
type recordScanner struct {
	rec                         store.Record
	position, version, causedBy int64
	args                        []any
}

func newRecordScanner(before ...any) *recordScanner {
	sc := &recordScanner{}
	r, m := &sc.rec, &sc.rec.Metadata
	sc.args = append(before, &sc.position, &r.Stream.Type, &r.Stream.ID, &sc.version, &r.RecordedAt, &r.Data, &r.Case,
		&r.TraceContext, &m.Command, &m.RunID, &sc.causedBy, &m.CorrelationID, &m.Actor)
	return sc
}

// scan reads the row into the scanner's record.
func (sc *recordScanner) scan(rows interface{ Scan(...any) error }) error {
	if err := rows.Scan(sc.args...); err != nil {
		return err
	}
	sc.rec.Position, sc.rec.Version, sc.rec.Metadata.CausedBy = uint64(sc.position), uint64(sc.version), uint64(sc.causedBy)
	return nil
}

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isUniqueViolation(err, "")
}

// IsTransient implements store.Store.
func (s *Store) IsTransient(err error) bool {
	return isTransient(err)
}

// isTransient reports whether err is PostgreSQL failing for a while.
func isTransient(err error) bool {
	if pgErr := new(pgconn.PgError); errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "08"), // connection exception
			pgErr.Code == "53300",                        // too many connections
			pgErr.Code == "40001", pgErr.Code == "40P01", // serialization failure, deadlock
			pgErr.Code == "57P01", pgErr.Code == "57P02", pgErr.Code == "57P03", // shutting down, starting up
			pgErr.Code == "55P03": // lock not available
			return true
		}
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) || errors.As(err, new(*pgconn.ConnectError)) {
		return true
	}
	// A connection lost mid-query: pgconn's own error (which says whether
	// it is safe to retry) around the I/O failure. An EOF or a network
	// error a handler gets from elsewhere is not the database's.
	var fromConn interface{ SafeToRetry() bool }
	var netErr net.Error
	return errors.As(err, &fromConn) && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &netErr))
}

// isUniqueViolation reports whether err is a unique violation, of the named
// constraint unless it is empty.
func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && (constraint == "" || pgErr.ConstraintName == constraint)
}

// querier is a *sql.DB, a *sql.Conn or a *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// MaxConns is the most connections the store's pool opens.
func (s *Store) MaxConns() int {
	return int(s.pool.Config().MaxConns)
}
