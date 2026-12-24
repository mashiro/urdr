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
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

const (
	maxTxRetries = 20
)

// Option configures a PostgreSQL database.
type Option func(*options)

type options struct {
	shards           int
	outcomeRetention time.Duration
}

// WithShards sets the number of logical shards in the event log (default 64).
// This is persisted on the first Migrate and must match on subsequent runs.
func WithShards(n int) Option {
	return func(o *options) { o.shards = n }
}

// WithOutcomeRetention sets how long explicit command outcomes remain
// eligible for duplicate replay before expiry and background pruning (0, the
// default, or less keeps them forever). After expiry the same command ID can
// execute again. Positive durations have a minimum of ten seconds.
func WithOutcomeRetention(d time.Duration) Option {
	return func(o *options) {
		o.outcomeRetention = 0
		if d > 0 {
			o.outcomeRetention = max(d, 10*time.Second)
		}
	}
}

type database struct {
	source atomic.Pointer[string]
	// tokens knows the epoch and the key that Migrate read with source.
	tokens    atomic.Pointer[commandtoken.Issuer]
	pool      *pgxpool.Pool
	shards    int
	retention time.Duration

	// shardTurns holds a value for each shard an append of this process is
	// being sent to (inTurn).
	shardTurns []chan struct{}

	// now is the clock events are recorded at instead of the process's, in a test.
	now func() time.Time
}

// newOptions applies opts to the defaults and panics if they are invalid.
func newOptions(opts []Option) options {
	o := options{
		shards: store.DefaultShards,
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
		pool:       pool,
		shards:     o.shards,
		retention:  o.outcomeRetention,
		shardTurns: make([]chan struct{}, o.shards),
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

// runTx executes fn inside a PostgreSQL SERIALIZABLE transaction,
// automatically retrying SQLSTATE 40001 serialization conflicts with jittered
// exponential backoff.
func (s *database) runTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return retryTx(ctx, func() error { return s.tryTx(ctx, indexScansSQL, fn) })
}

// tryTx is one attempt of runTx. The statements of setup travel with BEGIN.
func (s *database) tryTx(ctx context.Context, setup string, fn func(tx pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: beginSQL + "; " + setup}, fn)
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
		// or a change that commits during the wait fails this attempt.
		_, err := tx.Exec(ctx, lock)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "55P03" {
			return fmt.Errorf("%w: %w", errTablesInUse, err)
		}
		if err != nil {
			return err
		}
		return fn(tx)
	})
}

// readTx gives several reads the same snapshot. It locks out no writer and is
// never refused for a conflict, so it needs no retry. It takes more round trips
// than one statement.
func (s *database) readTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, fn)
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
	batch.Queue(batchIndexScansSQL)
	// Closing the batch confirms the implicit commit.
	return sendTxBatch(ctx, conn, &batch, queue, read)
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
