// Package sql is urdr's default adapter: the whole of store.Store in
// SQL that any database with several concurrent writers runs, and a
// Dialect for what differs between them (placeholders, the tables' DDL,
// upserts, error codes, session locks). A package for one database, such
// as github.com/mashiro/urdr/store/mysql, is a Dialect and the driver;
// this package imports no driver.
//
// It asks of the database: transactions at READ COMMITTED, row locks
// (SELECT ... FOR SHARE, FOR UPDATE, NOWAIT and SKIP LOCKED), lateral
// joins, and keys that are given to rows in increasing order.
//
// # The log
//
// An event's position is the key its INSERT gave it, which is not the
// order transactions commit in. The order projections, reactors and
// subscribers read is a second column, seq, which is empty until the
// event's transaction has committed: a sequencer, in a transaction of its
// own that locks the one row of urdr_log, numbers the committed events
// that have no seq yet, in the order of their positions, after the last
// seq given. Readers read by seq, so no event ever appears before one
// they have read, whenever its transaction commits. Positions stay what
// applications see: Reached and ReadAfter find a position's seq.
//
// A process that listens (Listen, which App.Run calls) holds a lease (a
// session lock, or one of the store's Leases: WithLeases) while it is
// the one that sequences: it does so as soon as a transaction of its own
// commits, or the store's Signal (WithSignal) tells it of another
// process's, and looks for other processes' events every sequencerPoll. A process that is not the one sequences its own
// events when they are still unnumbered after the store's delay
// (WithSequenceAfter), and one that does not listen at all, at once. The
// lease only saves work: the row lock of urdr_log is what keeps two
// sequencers apart. A process whose sequencer has not come round for a
// while, because the lock's connection hangs, does not leave its events
// to it, and gives the connection up (sequencerTimeout).
//
// A process that goes away without its connections being closed leaves
// sessions the database takes for idle, with what they hold. Those that
// hold what every process waits for (the transaction that sequences, the
// sequencer's lock, the lock of a projection's rebuilds) are sessions
// the database ends once they have sent no statement for guardAfter
// (Dialect.Guard).
//
// The sequencer finds the events to number by their positions, from a low
// watermark (urdr_log.low) below which every event is numbered. It moves
// up to a position only once no transaction that appends can still commit
// an event at or below it, which the barrier tells (see barrier.go).
//
// # Followers
//
// A projection's or reactor's place is the seq of the last event it
// passed (with its position, for display). It is written compare-and-set,
// from the seq its events were read after, in the transaction of what the
// events made it write: of two processes running the same follower, one
// records the place and the other rolls back. A projection's transaction
// locks its row first, so that the other waits rather than apply the same
// events; a reactor holds a lease while it reacts (a session lock, or one
// of the store's Leases), which only spares the other the reactions.
//
// # Signal and leases
//
// Nothing is correct because of what happens outside a transaction of
// the database. A coord.Signal (WithSignal) carries notices between the
// processes in place of each one's polls being the only way it learns of
// the others' changes; the polls go on. coord.Leases (WithLeases) take
// the place of the session locks of reactors and of the sequencer. A
// rebuild and Migrate keep their session locks, which they are correct
// by.
package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// Querier runs statements: a *sql.DB, a *sql.Conn or a *sql.Tx.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Dialect is what differs between the databases the adapter runs on. Its
// statements are written with ? placeholders and go through Rebind.
type Dialect interface {
	// Rebind rewrites a statement written with ? placeholders into the
	// database's.
	Rebind(query string) string

	// Schema returns the statements that create urdr's tables, each safe
	// to run again (CREATE TABLE IF NOT EXISTS). The tables and their
	// columns are those of the mysql package's, in the database's types:
	// times are Unix microseconds in 64-bit integers, and names, ids and
	// keys compare byte by byte. urdr_events.first_id, which the database
	// computes, is the stream's id on the stream's first event and NULL
	// on the others, and is indexed after stream_type.
	Schema() []string

	// TransactionalDDL reports whether CREATE TABLE and DROP TABLE roll
	// back with their transaction. A Dialect where they do not (they
	// commit it) is a Rebuilder too.
	TransactionalDDL() bool

	// Now is an expression for the database's clock, in Unix
	// microseconds.
	Now() string

	// InsertIgnore rewrites an INSERT ... VALUES statement so that it
	// inserts nothing, without failing, when a row with its key exists.
	InsertIgnore(insert string) string

	// Upsert rewrites an INSERT ... VALUES statement so that, when a row
	// with its key (the columns keys) exists, it sets that row's columns
	// set to the statement's values instead.
	Upsert(insert string, keys, set []string) string

	// Insert runs an INSERT that inserts at most one row into a table
	// whose key column id the database generates, and returns the key
	// and how many rows it inserted.
	Insert(ctx context.Context, q Querier, insert, id string, args ...any) (key, rows int64, err error)

	// IsUniqueViolation reports whether the error is the database
	// rejecting a duplicate unique value.
	IsUniqueViolation(err error) bool

	// IsTransient reports whether the error is the database failing for
	// a while, as store.Database's IsTransient says.
	IsTransient(err error) bool
	// IsDeadlock reports whether the database rolled the transaction
	// back to end a deadlock or a conflict between transactions, so that
	// running it again may succeed. Append runs its transaction again.
	IsDeadlock(err error) bool

	// Lock takes the lock named for the connection's session, in the
	// connection's database, waiting until ctx ends; TryLock takes it
	// only if it is free; Unlock releases it. The session ending
	// releases it too.
	Lock(ctx context.Context, conn *sql.Conn, name string) error
	TryLock(ctx context.Context, conn *sql.Conn, name string) (bool, error)
	Unlock(ctx context.Context, conn *sql.Conn, name string) error

	// Guard has the database end the connection's session, and with it
	// its transaction and the locks it holds, once the session has
	// waited for its client's next statement for d: a client that went
	// away without the connection being closed (its machine stopped, the
	// network dropped) is otherwise taken for one that is idle, for as
	// long as the server's own limits allow. It shortens the limit the
	// session has and never lengthens it. Unguard gives the session its
	// limit back, for a connection that returns to the pool. A database
	// that has no such limit does nothing in either.
	Guard(ctx context.Context, conn *sql.Conn, d time.Duration) error
	Unguard(ctx context.Context, conn *sql.Conn) error
}

// Rebuilder is a Dialect whose DDL commits the transaction it runs in, so
// that a projection's tables cannot be dropped, created and filled in one
// transaction. Their new version is built in a schema of its own, the
// shadow, and then takes the place of the old one at once (see
// rebuild.go). A Rebuilder's database must read, at READ COMMITTED, the
// rows a statement joins to a row it waited to lock as they are after
// the wait, as InnoDB does (see lockPlaceRebuilding).
type Rebuilder interface {
	// Shadow makes an empty schema for building the named projection's
	// tables, which no other rebuild uses, this projection's later ones
	// included, and makes it the default of the connection, which is
	// used for nothing else afterwards. It first drops the schemas that
	// earlier rebuilds of the projection left behind: the caller holds
	// the session lock of the projection's rebuilds, so no other one is
	// in progress.
	Shadow(ctx context.Context, conn *sql.Conn, projection string) (Shadow, error)

	// Swapped reports whether the Swap with the token happened.
	Swapped(ctx context.Context, q Querier, token string) (bool, error)

	// Forget removes what tells that the Swap with the token happened.
	Forget(ctx context.Context, q Querier, token string) error

	// Swaps returns the tokens of the Swaps that Swapped finds.
	Swaps(ctx context.Context, q Querier) ([]string, error)
}

// Shadow is a schema in which a projection's tables are built.
type Shadow interface {
	// Resume begins a transaction on the connection again, for tx's next
	// statements: the DDL that ran through tx committed it.
	Resume(ctx context.Context, tx *sql.Tx) error

	// Swap moves, atomically, the named tables of the shadow into the
	// schema the shadow was made beside, in place of the ones there, and
	// leaves there what Swapped finds for the token. It runs on conn,
	// which holds the session lock of the projection's rebuilds and is
	// in that schema, and on nothing else: the session that swaps is the
	// one that holds the lock, so that the lock is free only once the
	// swap has happened or can no longer happen, also when Swap returns
	// an error, or the connection fails, while the database still runs
	// the statement. Swap bounds how long the statement waits and runs.
	Swap(ctx context.Context, conn *sql.Conn, tables []string, token string) error

	// Close drops the shadow and what is left in it. It needs no lock:
	// the shadow is one rebuild's.
	Close(ctx context.Context) error
}

// Store stores urdr's events in a SQL database, in the database's
// Dialect.
type Store struct {
	db *sql.DB
	d  Dialect

	sequenceAfter time.Duration
	// sender publishes to the Signal the store was given, and leaser asks
	// the Leases it was given; nil without them.
	sender *relay.Sender
	leaser *relay.Leaser
	// tracer starts the store's spans (Trace).
	tracer *tracing.Tracer

	rebinds sync.Map // statement, as written → as the database takes it

	mu sync.Mutex
	// txs are the store's transactions running.
	txs map[*sql.Tx]*txState
	// listeners are the Listen calls running.
	listeners map[*relay.Inbox]struct{}
	// fallback is whether the timer that sequences this process's own
	// events is set.
	fallback bool

	// sequencing is the connection the process sequences on (see
	// sequence), kept from one round to the next.
	seq sequencing

	// listening counts the Listen calls running, and sequencers those of
	// them that hold the sequencer's lock.
	listening, sequencers atomic.Int32
	// beat is when this process's sequencer last came round while it
	// held the lock, in Unix nanoseconds.
	beat atomic.Int64
	// committed wakes the sequencers of the Listen calls.
	committed chan struct{}
	// dirty counts the events sequenced since the low watermark's bound
	// was last moved up, and bounded is when that was, in Unix
	// nanoseconds.
	dirty, bounded atomic.Int64
	// bounding is whether a move of the bound is in progress.
	bounding atomic.Bool
	// changed counts what may have paused a reactor: this process's
	// Pause, the coord.NoticeResumed its Listen calls were told of, and
	// their beginning to listen, for a pause made while none did. A
	// reactor that has events looks at it between them (React), since
	// the statements that record its place cannot tell it of a pause.
	changed atomic.Uint64
}

var _ store.Store = (*Store)(nil)

// Option configures New.
type Option func(*Store)

// WithSequenceAfter sets how long a process that is not the one
// sequencing leaves its own committed events to that one before it
// sequences them itself (250 ms by default).
func WithSequenceAfter(d time.Duration) Option {
	return func(s *Store) { s.sequenceAfter = d }
}

// WithSignal makes the store announce its changes through the signal,
// and learn of the other processes' from it, in place of telling only
// this process's Listen calls: with a signal that reaches every process,
// such as coord/redis's, a process learns of another's changes at
// once rather than on its next poll. The polls go on all the same, so a
// signal that loses notices, or fails, only delays what they tell.
func WithSignal(signal coord.Signal) Option {
	return func(s *Store) { s.sender = &relay.Sender{Signal: signal} }
}

// WithLeases makes the store take the leases of what one process at a
// time should do (a reactor's partition, sequencing) from leases in
// place of the database's session locks, which each keep a connection
// while held. Leases only save work here: places are recorded
// compare-and-set, so two processes that both hold a lease do the work
// twice and record it once. While leases fails, or gives no answer
// within a second, the store takes the database's locks. What is correct only while no one else does it (a
// projection's rebuild, Migrate) keeps the database's locks.
func WithLeases(leases coord.Leases) Option {
	return func(s *Store) { s.leaser = &relay.Leaser{Leases: leases} }
}

// New returns a Store on the database, which speaks the dialect. Its
// connections run transactions at READ COMMITTED.
func New(db *sql.DB, d Dialect, opts ...Option) *Store {
	s := &Store{db: db, d: d, sequenceAfter: 250 * time.Millisecond,
		txs: map[*sql.Tx]*txState{}, listeners: map[*relay.Inbox]struct{}{}, committed: make(chan struct{}, 1),
		tracer: &tracing.Tracer{}}
	for _, opt := range opts {
		opt(s)
	}
	if s.sender != nil {
		s.sender.Tracer = s.tracer
	}
	if s.leaser != nil {
		s.leaser.Tracer = s.tracer
	}
	s.seq.turn = make(chan struct{}, 1)
	s.seq.idle = time.AfterFunc(time.Hour, s.releaseSequencing)
	s.seq.idle.Stop()
	return s
}

// DB implements store.Store.
func (s *Store) DB() *sql.DB { return s.db }

// InTransaction implements store.Store: false, since every call runs in
// a transaction of its own.
func (s *Store) InTransaction(context.Context) bool { return false }

// Trace implements store.Store. The store's spans are the parents of
// the statements they run, which an instrumented *sql.DB (otelsql, or
// otelpgx on a pgx pool) reports under them.
func (s *Store) Trace(tp trace.TracerProvider) { s.tracer.Use(tp) }

// Dialect returns the store's dialect.
func (s *Store) Dialect() Dialect { return s.d }

// MaxConns is the most connections the database opens, for App.Run's
// warning when they are too few.
func (s *Store) MaxConns() int {
	if n := s.db.Stats().MaxOpenConnections; n > 0 {
		return n
	}
	return math.MaxInt32
}

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool { return s.d.IsUniqueViolation(err) }

// IsTransient implements store.Store.
func (s *Store) IsTransient(err error) bool { return s.d.IsTransient(err) }

// q returns the statement as the database takes it.
func (s *Store) q(query string) string {
	if v, ok := s.rebinds.Load(query); ok {
		return v.(string)
	}
	bound := s.d.Rebind(query)
	s.rebinds.Store(query, bound)
	return bound
}

// now is the dialect's clock, in a statement.
func (s *Store) now() string { return s.d.Now() }

func (s *Store) exec(ctx context.Context, q Querier, query string, args ...any) (int64, error) {
	res, err := q.ExecContext(ctx, s.q(query), args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) query(ctx context.Context, q Querier, query string, args ...any) (*sql.Rows, error) {
	return q.QueryContext(ctx, s.q(query), args...)
}

func (s *Store) row(ctx context.Context, q Querier, query string, args ...any) *sql.Row {
	return q.QueryRowContext(ctx, s.q(query), args...)
}

// placeholders is n placeholders separated by commas, for an IN list.
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

// anys is the strings as arguments.
func anys(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

func fromMicros(us int64) time.Time { return time.UnixMicro(us) }

// schemaTable records the digest of the dialect's schema once it is in
// place, so that Migrate runs it again only when it changed: its
// statements would take locks that conflict with the processes running
// meanwhile even when there is nothing to change.
const schemaTable = `CREATE TABLE IF NOT EXISTS urdr_schema (digest VARCHAR(64) NOT NULL PRIMARY KEY)`

// Migrate implements store.Store. Where DDL commits its transaction
// (Dialect.TransactionalDDL), urdr's tables are created before the
// transaction also runs in, and what also creates is not rolled back
// with it.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	return s.withLock(ctx, "urdr:migrate", func(conn *sql.Conn) error {
		digest := schemaDigest(s.d)
		create := func(q Querier) error {
			if _, err := q.ExecContext(ctx, schemaTable); err != nil {
				return err
			}
			var n int
			if err := s.row(ctx, q, `SELECT count(*) FROM urdr_schema WHERE digest = ?`, digest).Scan(&n); err != nil || n > 0 {
				return err
			}
			for _, stmt := range s.d.Schema() {
				if _, err := q.ExecContext(ctx, stmt); err != nil {
					return err
				}
			}
			if _, err := s.exec(ctx, q, `DELETE FROM urdr_schema`); err != nil {
				return err
			}
			_, err := s.exec(ctx, q, `INSERT INTO urdr_schema (digest) VALUES (?)`, digest)
			return err
		}
		if !s.d.TransactionalDDL() {
			if err := create(conn); err != nil {
				return err
			}
		}
		err := s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
			if s.d.TransactionalDDL() {
				if err := create(tx); err != nil {
					return err
				}
			}
			// Only the rows that are missing: an insert that finds its row
			// waits for whoever holds it, and the sequencer and a gate hold
			// theirs while they wait for each other's.
			for _, seed := range []struct{ table, insert string }{
				{"urdr_log", `INSERT INTO urdr_log (id, seq, low, safe) VALUES (1, 0, 0, 0)`},
				{"urdr_gate", `INSERT INTO urdr_gate (id) VALUES (1)`},
				{"urdr_resumes", `INSERT INTO urdr_resumes (id, n) VALUES (1, 0)`},
			} {
				var n int
				if err := s.row(ctx, tx, `SELECT count(*) FROM `+seed.table).Scan(&n); err != nil {
					return err
				}
				if n > 0 {
					continue
				}
				if _, err := s.exec(ctx, tx, s.d.InsertIgnore(seed.insert)); err != nil {
					return err
				}
			}
			var gens int
			if err := s.row(ctx, tx, `SELECT count(*) FROM urdr_barrier`).Scan(&gens); err != nil {
				return err
			}
			if gens == 0 {
				if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_barrier (gen, gated) VALUES (1, FALSE)`)); err != nil {
					return err
				}
			}
			if also == nil {
				return nil
			}
			return also(ctx, tx)
		})
		if err != nil {
			return err
		}
		return s.sweep(ctx, conn)
	})
}

// txState is what the store keeps of a transaction of its own.
type txState struct {
	// notices are announced once the transaction commits.
	notices []coord.Notice
	// appended is whether it appended events, which the sequencer is
	// told of once it commits.
	appended bool
	// shadow is set for the transaction a projection's tables are built
	// in (rebuildShadow).
	shadow *shadowState
	// follows names the projection whose row the transaction locked
	// while no new tables of it waited to be put in place (lockFollower,
	// where tables are rebuilt in a shadow): a rebuild waits for the
	// transaction before it puts any in place.
	follows string
}

// state returns what the store keeps of the transaction, or nil when it
// is not one of the store's.
func (s *Store) state(tx *sql.Tx) *txState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.txs[tx]
}

// later announces the notices once the transaction commits. In a
// transaction that is not the store's they are left to the listeners'
// polls.
func (s *Store) later(tx *sql.Tx, ns ...coord.Notice) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.txs[tx]; st != nil {
		st.notices = append(st.notices, ns...)
	}
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(ctx, tx, &txState{}, fn)
}

// inConnTx runs fn in a transaction on the connection.
func (s *Store) inConnTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return s.run(ctx, tx, &txState{}, fn)
}

// run runs fn in the transaction and commits it, then announces what fn
// said to; it rolls back when fn fails or panics.
func (s *Store) run(ctx context.Context, tx *sql.Tx, st *txState, fn func(*sql.Tx) error) error {
	s.mu.Lock()
	s.txs[tx] = st
	s.mu.Unlock()
	done, committed := false, false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
		s.mu.Lock()
		delete(s.txs, tx)
		s.mu.Unlock()
		if committed {
			s.announce(ctx, st.notices...)
			if st.appended {
				s.appended(ctx)
			}
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	done = true
	err := tx.Commit()
	committed = err == nil
	return err
}

// withLock runs fn on a connection of its own that holds the named lock
// for its session.
func (s *Store) withLock(ctx context.Context, name string, fn func(*sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := s.d.Lock(ctx, conn, name); err != nil {
		// Cancelled, it may have taken the lock all the same.
		discard(conn)
		return err
	}
	defer func() {
		// Bounded: on a connection that hangs, it would wait until the
		// system gives the connection up; discarded, the connection's
		// session ending releases the lock.
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := s.d.Unlock(uctx, conn, name); err != nil {
			discard(conn)
		}
	}()
	return fn(conn)
}

// withLease runs fn on a connection of its own while the process holds
// the named lease: the Leases' when the store has them, they answer and,
// with within not zero, give the lease within it, or else the database's
// session lock (withLock). Either only spares other processes the work.
// lost is closed once a lease of the Leases may no longer be the
// process's; it is nil under the database's lock.
func (s *Store) withLease(ctx context.Context, name string, within time.Duration, fn func(conn *sql.Conn, lost <-chan struct{}) error) error {
	locked := func(conn *sql.Conn) error { return fn(conn, nil) }
	if s.leaser == nil {
		return s.withLock(ctx, name, locked)
	}
	lease, ok, err := s.leaser.Acquire(ctx, name, within)
	if err != nil {
		return err
	}
	if !ok {
		return s.withLock(ctx, name, locked)
	}
	defer s.leaser.Release(ctx, name, lease)
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return fn(conn, lease.Lost())
}

// guardAfter is how long the database lets a session that holds what
// keeps every process waiting (the row of urdr_log, the session lock of
// a projection's rebuilds, the sequencer's) wait for its client's next
// statement before it ends the session (Dialect.Guard). The store's own
// statements on such a session follow each other at once, or every
// lockKeepAlive at most.
const guardAfter = 20 * time.Second

// withGuardedLock is withLock on a session the database ends, releasing
// the lock, once its client has gone silent for guardAfter: fn keeps the
// connection in use (keepAlive) while it works elsewhere.
func (s *Store) withGuardedLock(ctx context.Context, name string, fn func(*sql.Conn) error) error {
	return s.withLock(ctx, name, func(conn *sql.Conn) error {
		if err := s.d.Guard(ctx, conn, guardAfter); err != nil {
			discard(conn)
			return err
		}
		defer func() {
			uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := s.d.Unguard(uctx, conn); err != nil {
				discard(conn)
			}
		}()
		return fn(conn)
	})
}

// discard closes a connection whose session may hold a lock, or has
// another default schema, so that it does not go back to the pool.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

// errLost is a follower's place having moved since its events were read:
// another process recorded them.
var errLost = errors.New("store/sql: another process moved the position")
