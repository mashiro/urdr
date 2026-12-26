// Package postgres implements urdr.Cell on PostgreSQL using pgx/v5.
//
// Events are stored in a sharded log (default 64 shards) with per-shard
// contiguous sequences assigned inside SERIALIZABLE transactions. Transient
// serialization conflicts (SQLSTATE 40001) are retried automatically.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
)

const (
	maxTxRetries = 20
)

// Option configures a PostgreSQL database.
type Option func(*options)

type options struct {
	shards           int
	outcomeRetention time.Duration
	tokenLifetime    time.Duration
}

// WithShards sets the number of logical shards in the event log (default 64).
// This is persisted on the first Migrate and must match on subsequent runs.
func WithShards(n int) Option {
	return func(o *options) { o.shards = n }
}

// WithOutcomeRetention sets how long explicit command outcomes remain
// eligible for duplicate replay before expiry and background pruning (0, the
// default, or less keeps them forever). After expiry the same command ID can
// execute again, unless the request was prepared (urdr.CommandClient). An
// outcome keeps the retention that applied when it was recorded. Positive
// durations have a minimum of ten seconds.
func WithOutcomeRetention(d time.Duration) Option {
	return func(o *options) {
		o.outcomeRetention = 0
		if d > 0 {
			o.outcomeRetention = max(d, 10*time.Second)
		}
	}
}

// WithTokenLifetime sets how long after its commit the token of a command
// answers whether a subscriber passed it (default 24 hours). Later the token is
// refused, also when the subscriber passed. This does not change how long the
// outcome is kept (WithOutcomeRetention), and a command sent again returns its
// first token without extending it. It panics unless d is positive.
func WithTokenLifetime(d time.Duration) Option {
	if d <= 0 {
		panic("postgres: the token lifetime must be positive")
	}
	return func(o *options) { o.tokenLifetime = d }
}

type database struct {
	// bound is the identity that Migrate read. Every transaction that writes
	// checks that the database still has its epoch.
	bound         atomic.Pointer[binding]
	pool          *pgxpool.Pool
	shards        int
	retention     time.Duration
	tokenLifetime time.Duration

	// shardTurns holds a value for each shard an append of this process is
	// being sent to (inTurn).
	shardTurns []chan struct{}

	// deletionTurn holds a value while this process deletes a stream
	// (deleteStream).
	deletionTurn chan struct{}

	// now is the process's clock, or another one in a test.
	now func() time.Time
}

// newOptions applies opts to the defaults and panics if they are invalid.
func newOptions(opts []Option) options {
	o := options{
		shards:        64,
		tokenLifetime: commandtoken.DefaultLifetime,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if o.shards < 1 || o.shards > 1024 {
		panic(fmt.Sprintf("postgres: invalid shard count %d (want 1..1024)", o.shards))
	}
	return o
}

func newStore(pool *pgxpool.Pool, o options) *database {
	s := &database{
		now:           time.Now,
		pool:          pool,
		shards:        o.shards,
		retention:     o.outcomeRetention,
		tokenLifetime: o.tokenLifetime,
		shardTurns:    make([]chan struct{}, o.shards),
		deletionTurn:  make(chan struct{}, 1),
	}
	for i := range s.shardTurns {
		s.shardTurns[i] = make(chan struct{}, 1)
	}
	return s
}

// Close closes the underlying connection pool.
func (s *database) Close() { s.pool.Close() }

// OutcomeRetention returns the retention set by WithOutcomeRetention.
func (s *database) OutcomeRetention() time.Duration { return s.retention }

// IsUniqueViolation reports whether err is PostgreSQL/PostgreSQL SQLSTATE 23505.
func (s *database) IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// isRetryableTxErr reports whether PostgreSQL surely rolled back a transaction
// that can succeed when it runs again. A lost connection leaves that open.
func isRetryableTxErr(err error) bool {
	if errors.Is(err, errTablesInUse) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// The store's transactions are SERIALIZABLE, and keep PostgreSQL from
// scanning a table from end to end where an index serves. Such a scan, which
// PostgreSQL prefers for a table of few rows, locks all of the table under
// SERIALIZABLE, so that transactions changing different rows of it by key
// fail each other with SQLSTATE 40001: urdr's own small tables, and those an
// application writes in an inline callback. The setting is
// local to the transaction and travels with BEGIN.
const (
	beginSQL      = "BEGIN ISOLATION LEVEL SERIALIZABLE"
	indexScansSQL = "SET LOCAL enable_seqscan = off"
)

// A batch without BEGIN sets the same: the isolation level before its first
// query, and the setting for its transaction alone. SET TRANSACTION and SET
// LOCAL warn outside a transaction block, which the batch's is not.
const (
	batchIsolationSQL  = "SET transaction_isolation TO 'serializable'"
	batchIndexScansSQL = "SELECT set_config('enable_seqscan', 'off', true)"
)

// fenceSQL fails a transaction of a process that opened the database before a
// restore. The restore writes the same row, so under SERIALIZABLE it also
// conflicts with a transaction that read the row before. The failing cast
// names the row, or PostgreSQL would evaluate it while planning.
func (s *database) fenceSQL() string {
	b := s.bound.Load()
	if b == nil {
		return `0`
	}
	return `CASE WHEN ` + currentEpoch + `<>'` + b.Epoch() + `' THEN ('` + restoredText + `' || ` + currentEpoch + `)::int END`
}

// restored tells whether a subscriber without a marker is paused, as in
// cellstate.Marker. A database open for recovery is not bound.
func (s *database) restored() bool {
	b := s.bound.Load()
	return b == nil || b.Restored()
}

// inEpoch is a condition that fails a read of a process that opened the
// database before a restore. It names no table of the query, so PostgreSQL
// evaluates it once before the first row, also when there is none, and in the
// snapshot of the rows. LIMIT 0 is the exception: nothing is evaluated then.
func (s *database) inEpoch() string {
	if s.bound.Load() == nil {
		return `true`
	}
	return `(` + s.fenceSQL() + `) IS NULL`
}

// current runs a query that ends in its WHERE clause in the current epoch.
type current struct{ *database }

func (c current) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return c.pool.Query(ctx, sql+" AND "+c.inEpoch(), args...)
}

// readTx gives several reads the same snapshot, in the current epoch. It takes
// more round trips than one statement with inEpoch.
func (s *database) readTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return fenced(pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT " + s.fenceSQL()}, fn))
}

const currentEpoch = `(SELECT value FROM urdr_meta WHERE key='epoch')`

const restoredText = "urdr: the database was restored to epoch "

// fenced translates the failure of fenceSQL.
func fenced(err error) error {
	if err != nil && strings.Contains(err.Error(), restoredText) {
		return cellatomic.Restored()
	}
	return err
}

// checkEnds confirms that new events get positions after every event and after
// the end of every earlier epoch.
func (s *database) checkEnds(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT s.shard,s.seq,EXISTS(SELECT FROM urdr_events e WHERE e.shard=s.shard AND e.seq>s.seq) FROM urdr_shards s`)
	if err != nil {
		return err
	}
	b := s.bound.Load()
	var shard int16
	var seq uint64
	var beyond bool
	_, err = pgx.ForEachRow(rows, []any{&shard, &seq, &beyond}, func() error {
		if shard < 0 || int(shard) >= s.shards {
			return connect.Errorf(connect.CodeDataLoss, "postgres: the database has a shard %d beyond its %d shards", shard, s.shards)
		}
		if beyond || b.EndsAfter(int(shard), logKey(seq)) {
			return connect.Errorf(connect.CodeDataLoss, "postgres: shard %d counts fewer events than it had: restore the whole database", shard)
		}
		return nil
	})
	return err
}

// known refuses an event that was committed after a restore this process does
// not know. Its position would otherwise get an epoch of this process.
func (s *database) known(epoch string) error {
	b := s.bound.Load()
	if b == nil || epoch == b.Epoch() || b.History().Has(epoch) {
		return nil
	}
	return cellatomic.Restored()
}

// runTx executes fn inside a PostgreSQL SERIALIZABLE transaction,
// automatically retrying SQLSTATE 40001 serialization conflicts with jittered
// exponential backoff.
func (s *database) runTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return retryTx(ctx, func() error { return s.tryTx(ctx, indexScansSQL, fn) })
}

// tryTx is one attempt of runTx. The statements of setup travel with BEGIN.
func (s *database) tryTx(ctx context.Context, setup string, fn func(tx pgx.Tx) error) error {
	return fenced(pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: beginSQL + "; " + setup + "; SELECT " + s.fenceSQL()}, fn))
}

// runTxLocking is runTx for a transaction that other work could fail in every
// attempt. The first attempt runs beside that work. The one after a conflict
// starts with lock, a LOCK statement that keeps the work out. If the tables are
// in use for too long, the next attempt runs beside the work again. No attempt
// keeps its locks for long if the process is gone.
func (s *database) runTxLocking(ctx context.Context, lock string, fn func(tx pgx.Tx) error) error {
	conflict := false
	return retryTx(ctx, func() error {
		var err error
		if conflict {
			err = s.tryLockedTx(ctx, lock, fn)
		} else {
			err = s.tryTx(ctx, indexScansSQL+"; "+limitIdleSQL, fn)
		}
		conflict = isRetryableTxErr(err) && !errors.Is(err, errTablesInUse)
		return err
	})
}

// While a transaction holds a table lock or waits for one, all later writers of
// the table wait behind it. maxLockWait is the longest time it may wait for each
// table. maxTxIdle is the longest time that a transaction of runTxLocking may
// wait for the next statement of the process, which may be gone.
const (
	maxLockWait = 300 * time.Millisecond
	maxTxIdle   = 2 * time.Second
)

// limitIdleSQL sets maxTxIdle for one transaction unless the session has a
// stricter limit. It travels with BEGIN. Being a query, it takes the snapshot,
// so it cannot come before a LOCK statement.
var limitIdleSQL = fmt.Sprintf(`SELECT set_config('idle_in_transaction_session_timeout','%[1]d',true)
 WHERE current_setting('idle_in_transaction_session_timeout')::interval NOT BETWEEN '1ms' AND '%[1]dms'`, maxTxIdle.Milliseconds())

// errTablesInUse says that a transaction with a LOCK statement has given up
// waiting. It has rolled back and changed nothing.
var errTablesInUse = errors.New("postgres: another transaction uses the tables")

// tryLockedTx is one attempt of a transaction that starts with lock. Its limits
// end with it and leave stricter ones of the session as they are.
func (s *database) tryLockedTx(ctx context.Context, lock string, fn func(tx pgx.Tx) error) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	// The transaction itself cannot read its settings with a query, which would
	// take the snapshot before the locks.
	var wait, idle int64
	if err := conn.QueryRow(ctx, `SELECT least($1,min(nullif(setting::int8,0)) FILTER (WHERE name='lock_timeout')),
 least($2,min(nullif(setting::int8,0)) FILTER (WHERE name='idle_in_transaction_session_timeout'))
 FROM pg_settings WHERE name IN ('lock_timeout','idle_in_transaction_session_timeout')`,
		once, maxLockWait.Milliseconds(), maxTxIdle.Milliseconds()).Scan(&wait, &idle); err != nil {
		return err
	}
	begin := fmt.Sprintf("%s; %s; SET LOCAL lock_timeout = %d; SET LOCAL idle_in_transaction_session_timeout = %d", beginSQL, indexScansSQL, wait, idle)
	return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{BeginQuery: begin}, func(tx pgx.Tx) error {
		// LOCK takes no snapshot. It must come before every statement that does,
		// also before the fence, or a change that commits during the wait fails
		// this attempt.
		if _, err := tx.Exec(ctx, lock+"; SELECT "+s.fenceSQL()); err != nil {
			return fenced(waitedTooLong(err))
		}
		return fn(tx)
	})
}

// waitedTooLong turns the end of a wait by lock_timeout into errTablesInUse.
func waitedTooLong(err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "55P03" {
		return fmt.Errorf("%w: %w", errTablesInUse, err)
	}
	return err
}

// once sends a statement without preparing it, as the first argument of a
// query: a statement a connection has not sent before is prepared in a
// round trip of its own, which one a process sends once as it starts would
// pay each time.
const once = pgx.QueryExecModeExec

// batchTx is one attempt of runBatchTx.
func (s *database) batchTx(ctx context.Context, queue func(*pgx.Batch), read func(br pgx.BatchResults, statements int) error) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	defer rollbackUnlessIdle(ctx, conn)
	var batch pgx.Batch
	batch.Queue(batchIsolationSQL)
	batch.Queue(batchIndexScansSQL + ", " + s.fenceSQL())
	// Closing the batch confirms the implicit commit.
	return fenced(sendTxBatch(ctx, conn, &batch, queue, read))
}

// sendTxBatch consumes the transaction setup statements before handing
// the caller its own results. Close reports any remaining server error.
func sendTxBatch(ctx context.Context, conn *pgxpool.Conn, batch *pgx.Batch, queue func(*pgx.Batch), read func(pgx.BatchResults, int) error) error {
	setup := batch.Len()
	queue(batch)
	br := conn.SendBatch(ctx, batch)
	for range setup {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return err
		}
	}
	if err := read(br, batch.Len()-setup); err != nil {
		_ = br.Close()
		return err
	}
	return br.Close()
}

// rollbackUnlessIdle rolls back the transaction a failed statement, an error
// or a panic left open on conn, so that the pool reuses the connection.
func rollbackUnlessIdle(ctx context.Context, conn *pgxpool.Conn) {
	if conn.Conn().IsClosed() || conn.Conn().PgConn().TxStatus() == 'I' {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_, _ = conn.Exec(cleanup, "ROLLBACK")
}

// retryTx retries a complete transaction, never an individual failed statement.
func retryTx(ctx context.Context, fn func() error) error {
	backoff := 2 * time.Millisecond
	for attempt := range maxTxRetries {
		err := fn()
		if err == nil {
			return nil
		}
		if !isRetryableTxErr(err) || attempt+1 == maxTxRetries || ctx.Err() != nil {
			return err
		}
		if !sleepJitter(ctx, backoff) {
			return ctx.Err()
		}
		backoff = min(backoff*2, 100*time.Millisecond)
	}
	return errors.New("postgres: transaction retry limit exceeded")
}

func sleepJitter(ctx context.Context, base time.Duration) bool {
	jitter := time.Duration(rand.Int64N(int64(base/2 + 1)))
	t := time.NewTimer(base + jitter)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// inTurn runs send, which sends an append that moves the sequences of shards
// and has its answer, while no other append of this process is being sent to
// one of them. An append that moves none waits for nothing. Two
// transactions that move one shard's sequence at once cannot both commit
// under SERIALIZABLE: PostgreSQL makes the second wait for the first and then
// refuses it, and it is sent again. Taking turns in the process saves those
// round trips; the appends of other processes are still refused that way,
// which is what keeps a shard's sequence without gaps. The turns are taken in
// the order of the shards, so that two appends to the same two shards cannot
// each wait for the other.
func (s *database) inTurn(ctx context.Context, shards []int16, send func() error) error {
	if len(shards) > 1 {
		shards = slices.Clone(shards)
		slices.Sort(shards)
		shards = slices.Compact(shards)
	}
	for i, sh := range shards {
		select {
		case s.shardTurns[sh] <- struct{}{}:
		case <-ctx.Done():
			for _, held := range shards[:i] {
				<-s.shardTurns[held]
			}
			return ctx.Err()
		}
	}
	defer func() {
		for _, sh := range shards {
			<-s.shardTurns[sh]
		}
	}()
	return send()
}
