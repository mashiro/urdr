// Package postgres implements store.Store on PostgreSQL using pgx/v5.
//
// Events are stored in a sharded log (default 64 shards) with per-shard
// contiguous sequences assigned inside SERIALIZABLE transactions. Transient
// serialization conflicts (SQLSTATE 40001) are retried automatically.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/coalesce"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

const (
	defaultLeaseTTL     = 15 * time.Second
	defaultPollInterval = 100 * time.Millisecond
	maxTxRetries        = 20
)

// Option configures a PostgreSQL Store.
type Option func(*options)

type options struct {
	checkpointWriters int
	shards            int
	signal            coord.Signal
	leases            coord.Leases
	leaseTTL          time.Duration
	pollInterval      time.Duration
	outcomeRetention  time.Duration
}

// WithShards sets the number of logical shards in the event log (default 64).
// This is persisted on the first Migrate and must match on subsequent runs.
func WithShards(n int) Option {
	return func(o *options) { o.shards = n }
}

// WithOutcomeRetention sets how long explicit command outcomes remain
// eligible for duplicate replay before expiry and background pruning (0, the
// default, or less keeps them forever). After expiry the same command ID can
// execute again. An App on the store passes it to every command and purges
// expired outcomes while it runs. Unlike foundationdb.WithOutcomeRetention,
// short values are not raised.
func WithOutcomeRetention(d time.Duration) Option {
	return func(o *options) { o.outcomeRetention = max(d, 0) }
}

// WithCheckpointWriters limits concurrent checkpoint-only transactions per
// reactor in this store. Zero (the default) uses one writer per four Go CPUs,
// rounded up. Both modes are capped by the pool's maximum connections.
func WithCheckpointWriters(n int) Option {
	if n < 0 {
		panic("postgres: checkpoint writers must be nonnegative")
	}
	return func(o *options) { o.checkpointWriters = n }
}

// WithSignal configures an external coord.Signal (such as coord/redis) for
// cross-process change notifications.
func WithSignal(s coord.Signal) Option {
	return func(o *options) { o.signal = s }
}

// WithLeases configures external coord.Leases (such as coord/redis) for
// shard-group ownership. Falls back to urdr_leases on error.
func WithLeases(l coord.Leases) Option {
	return func(o *options) { o.leases = l }
}

// WithLeaseTTL sets the duration of database row leases in urdr_leases
// (default 15s).
func WithLeaseTTL(d time.Duration) Option {
	return func(o *options) { o.leaseTTL = d }
}

// WithPollInterval sets how often Listen polls PostgreSQL when no
// external Signal is active (default 100ms).
func WithPollInterval(d time.Duration) Option {
	return func(o *options) { o.pollInterval = d }
}

// Store implements store.Store on PostgreSQL.
type Store struct {
	cellReads    atomic.Bool
	progress     *coalesce.Group[checkpoint]
	source       atomic.Pointer[string]
	pool         *pgxpool.Pool
	shards       int
	signal       coord.Signal
	leases       coord.Leases
	leaseTTL     time.Duration
	pollInterval time.Duration
	retention    time.Duration

	tracer tracing.Tracer

	// strayLeases are the leases this process may have stored without
	// learning so, by name: the owners it asked with and when each expires.
	// shardTurns holds a value for each shard an append of this process is
	// being sent to (inTurn).
	shardTurns []chan struct{}

	strayMu     sync.Mutex
	strayLeases map[string]map[string]time.Time

	// renewed are the leases the process holds, which renewLoop renews
	// together while renewing is set.
	renewMu  sync.Mutex
	renewed  map[*dbLease]struct{}
	renewing bool

	// now is the clock events are recorded at instead of the process's, in a test.
	now func() time.Time

	// In-process notice fan-out so local commits wake local followers immediately.
	// seen are the shards' heads the poll last saw (SeenHeads).
	seenMu sync.Mutex
	seen   []uint64

	noticeMu   sync.Mutex
	noticeSubs map[uint64]chan coord.Notice
	noticeSeq  uint64

	// Outbound Signal coalescing queue.
	pubMu      sync.Mutex
	pubPending map[coord.Notice]struct{}
	pubRunning bool
}

var _ store.Store = (*Store)(nil)

// Open connects a pgxpool.Pool to connString, pings it and returns a Store
// that owns the pool: close it with Store.Close when done. Invalid options
// panic before Open connects.
func Open(ctx context.Context, connString string, opts ...Option) (*Store, error) {
	o := newOptions(opts)
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse config: %w", err)
	}
	if cfg.ConnConfig.Tracer == nil {
		cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithIncludeQueryParameters())
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return newStore(pool, o), nil
}

// New wraps an existing pgxpool.Pool as a Store. Store.Close closes the
// pool.
func New(pool *pgxpool.Pool, opts ...Option) *Store {
	return newStore(pool, newOptions(opts))
}

// newOptions applies opts to the defaults and panics if they are invalid.
func newOptions(opts []Option) options {
	o := options{
		shards:       store.DefaultShards,
		leaseTTL:     defaultLeaseTTL,
		pollInterval: defaultPollInterval,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if o.shards < 1 || o.shards > 1024 {
		panic(fmt.Sprintf("postgres: invalid shard count %d (want 1..1024)", o.shards))
	}
	return o
}

func newStore(pool *pgxpool.Pool, o options) *Store {
	s := &Store{
		pool:         pool,
		shards:       o.shards,
		signal:       o.signal,
		leases:       o.leases,
		leaseTTL:     o.leaseTTL,
		pollInterval: o.pollInterval,
		retention:    o.outcomeRetention,
		noticeSubs:   map[uint64]chan coord.Notice{},
		pubPending:   map[coord.Notice]struct{}{},
		shardTurns:   make([]chan struct{}, o.shards),
	}
	s.progress = coalesce.New(store.RecordTimeout, coalesce.Limits{
		Writers: o.checkpointWriters, MaxConns: pool.Stat().MaxConns(),
	}, s.commitProgress)
	for i := range s.shardTurns {
		s.shardTurns[i] = make(chan struct{}, 1)
	}
	return s
}

// Pool returns the underlying *pgxpool.Pool for a PostgreSQL store (or nil
// if s is not a *postgres.Store).
func Pool(s store.Store) *pgxpool.Pool {
	if cs, ok := s.(*Store); ok {
		return cs.pool
	}
	return nil
}

// Tx unwraps the underlying pgx.Tx from a store.Tx created by *postgres.Store.
// In a command's inline callback it first sends what the callback executed
// through tx, and from then on tx sends each statement as it is executed.
func Tx(tx store.Tx) pgx.Tx {
	switch t := tx.(type) {
	case *pgxTx:
		return t.tx
	case *inlineTx:
		if err := t.Immediately(t.ctx); t.tx == nil {
			// The append could not be sent: no transaction is open.
			return failedTx{err}
		}
		return t.tx
	}
	return nil
}

// Pool returns the underlying connection pool.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close closes the underlying connection pool.
func (s *Store) Close() { s.pool.Close() }

// OutcomeRetention returns the retention set by WithOutcomeRetention.
func (s *Store) OutcomeRetention() time.Duration { return s.retention }

// Shards returns the configured shard count.
func (s *Store) Shards() int { return s.shards }

// Ping verifies PostgreSQL connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Trace sets the tracer provider used for background spans.
func (s *Store) Trace(tp trace.TracerProvider) {
	if tp == nil {
		return
	}
	s.tracer.Use(tp)
}

// IsUniqueViolation reports whether err is PostgreSQL/PostgreSQL SQLSTATE 23505.
func (s *Store) IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// IsTransient reports whether err is a retryable PostgreSQL or network error.
func (s *Store) IsTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrMoving) || isRetryableTxErr(err) {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "UR001", // partition fenced
			pgErr.Code == "40P01",               // deadlock_detected
			pgErr.Code == "55P03",               // lock_not_available
			pgErr.Code == "57P01",               // admin_shutdown
			pgErr.Code == "57P02",               // crash_shutdown
			pgErr.Code == "57P03",               // cannot_connect_now
			pgErr.Code == "53300",               // too_many_connections
			strings.HasPrefix(pgErr.Code, "08"): // connection exception
			return true
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func isRetryableTxErr(err error) bool {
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
func (s *Store) runTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return s.runObservedTx(ctx, fn, nil)
}

// runObservedTx reports each attempt only after its commit or rollback finishes.
func (s *Store) runObservedTx(ctx context.Context, fn func(tx pgx.Tx) error, finished func(error, int, time.Duration)) error {
	started, attempt := time.Now(), 0
	return retryTx(ctx, func() error {
		attempt++
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: beginSQL + "; " + indexScansSQL})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		err = fn(tx)
		if err != nil {
			_ = tx.Rollback(ctx)
		} else {
			err = tx.Commit(ctx)
		}
		if finished != nil {
			finished(err, attempt, time.Since(started))
		}
		return err
	})
}

// once sends a statement without preparing it, as the first argument of a
// query: a statement a connection has not sent before is prepared in a
// round trip of its own, which one a process sends once as it starts would
// pay each time.
const once = pgx.QueryExecModeExec

// runBatchTx runs the statements queue queues as one SERIALIZABLE transaction
// in a single round trip, and read reads the results of the given number of
// statements. It retries serialization conflicts like runTx. The batch has
// neither BEGIN nor COMMIT: PostgreSQL runs the statements sent together as
// one transaction, commits it after the last, and rolls it back itself when
// one fails, so that a refused batch costs no ROLLBACK. A statement that must
// stop the commit has to fail. The batch names SERIALIZABLE itself, whatever
// the session's default. A statement not yet prepared on the connection costs
// one more round trip, once.
func (s *Store) runBatchTx(ctx context.Context, queue func(*pgx.Batch), read func(br pgx.BatchResults, statements int) error) error {
	return retryTx(ctx, func() error { return s.batchTx(ctx, queue, read) })
}

// batchTx is one attempt of runBatchTx.
func (s *Store) batchTx(ctx context.Context, queue func(*pgx.Batch), read func(br pgx.BatchResults, statements int) error) error {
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

func (s *Store) begunTx(ctx context.Context, queue func(*pgx.Batch), read func(br pgx.BatchResults, statements int) error, fn func(tx pgx.Tx) error) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	defer rollbackUnlessIdle(ctx, conn)
	if err := begin(ctx, conn, queue, read); err != nil {
		return err
	}
	tx := &begunTx{conn: conn.Conn()}
	if err := fn(tx); err != nil {
		return err
	}
	if tx.committed {
		return nil
	}
	return tx.Commit(ctx)
}

// begin opens a SERIALIZABLE transaction on conn with the statements queue
// queues, in one round trip, and read reads their results.
func begin(ctx context.Context, conn *pgxpool.Conn, queue func(*pgx.Batch), read func(br pgx.BatchResults, statements int) error) error {
	var batch pgx.Batch
	batch.Queue(beginSQL)
	batch.Queue(indexScansSQL)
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

// pgxTx adapts pgx.Tx to store.Tx.
type pgxTx struct {
	tx pgx.Tx
}

func (p *pgxTx) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := p.tx.Exec(ctx, sql, args...)
	return err
}

func (p *pgxTx) Query(ctx context.Context, sql string, args ...any) (store.Rows, error) {
	rows, err := p.tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return &pgxRows{rows: rows}, nil
}

func (p *pgxTx) QueryRow(ctx context.Context, sql string, args ...any) store.Row {
	return &pgxRow{row: p.tx.QueryRow(ctx, sql, args...)}
}

type pgxRows struct{ rows pgx.Rows }

func (r *pgxRows) Next() bool             { return r.rows.Next() }
func (r *pgxRows) Scan(dest ...any) error { return r.rows.Scan(dest...) }
func (r *pgxRows) Err() error             { return r.rows.Err() }
func (r *pgxRows) Close()                 { r.rows.Close() }

type pgxRow struct{ row pgx.Row }

func (r *pgxRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNoRows
	}
	return err
}

// Source returns the database identity persisted by Migrate, cached per store.
func (s *Store) Source(ctx context.Context) (string, error) {
	if id := s.source.Load(); id != nil {
		return *id, nil
	}
	var id string
	if err := s.pool.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key='source_id'`).Scan(&id); err != nil {
		return "", err
	}
	if id == "" {
		return "", errors.New("postgres: empty database identity")
	}
	s.source.Store(&id)
	return id, nil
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
func (s *Store) inTurn(ctx context.Context, shards []int16, send func() error) error {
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
