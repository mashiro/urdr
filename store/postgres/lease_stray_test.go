package postgres_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// lostAnswer is a connection that fails its next read, a moment after
// PostgreSQL had the time to run what was written, once it is armed.
type lostAnswer struct {
	net.Conn
	armed *atomic.Bool
}

func (c lostAnswer) Read(b []byte) (int, error) {
	if c.armed.CompareAndSwap(true, false) {
		time.Sleep(200 * time.Millisecond)
		return 0, errors.New("the answer is lost")
	}
	return c.Conn.Read(b)
}

// A lease whose acquisition was stored although its answer never arrived
// does not keep the process from taking the lease: nobody holds it.
func TestALeaseTakenWithoutAnAnswerDoesNotBlockItsProcess(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	var armed atomic.Bool
	dial := (&net.Dialer{}).DialContext
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return lostAnswer{conn, &armed}, nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Once before, so that the statement is prepared on the connection.
	warm, ok, err := s.AcquireLease(ctx, "warm")
	if err != nil || !ok {
		t.Fatalf("AcquireLease = %v, %v", ok, err)
	}
	if err := warm.Release(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	if _, ok, err := s.AcquireLease(ctx, "work"); ok || err == nil {
		t.Fatalf("AcquireLease whose answer is lost = %v, %v; want an error", ok, err)
	}
	// The lease is stored all the same.
	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_leases WHERE name = 'work'`).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("%d leases stored, %v; want the one whose answer was lost", stored, err)
	}
	lease, ok, err := s.AcquireLease(ctx, "work")
	if err != nil || !ok {
		t.Fatalf("AcquireLease after the one without an answer = %v, %v; want the lease", ok, err)
	}
	if err := lease.Release(ctx); err != nil {
		t.Fatal(err)
	}
	// Another process's lease is still respected.
	other := postgres.New(pool)
	held, ok, err := other.AcquireLease(ctx, "work")
	if err != nil || !ok {
		t.Fatalf("another process's AcquireLease = %v, %v; want the lease", ok, err)
	}
	defer func() { _ = held.Release(ctx) }()
	if _, ok, err := s.AcquireLease(ctx, "work"); err != nil || ok {
		t.Errorf("AcquireLease of a lease another process holds = %v, %v; want it refused", ok, err)
	}
}

// goneWithAnswer is a connection that, once it is armed, has its process
// go away a moment after PostgreSQL had the time to run what was written,
// before the answer is read.
type goneWithAnswer struct {
	net.Conn
	armed *atomic.Bool
	gone  context.CancelFunc
}

func (c goneWithAnswer) Read(b []byte) (int, error) {
	if c.armed.CompareAndSwap(true, false) {
		time.Sleep(200 * time.Millisecond)
		c.gone()
		return 0, errors.New("the answer is lost")
	}
	return c.Conn.Read(b)
}

// A process that stops while the answer to its acquisition is on the way
// attempts no more, so it leaves no lease behind: the process that takes
// its place would wait for the lease to expire.
func TestALeaseTakenWhileItsProcessStopsIsNotLeftBehind(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	var armed atomic.Bool
	running, stop := context.WithCancel(ctx)
	defer stop()
	dial := (&net.Dialer{}).DialContext
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return goneWithAnswer{conn, &armed, stop}, nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Once before, so that the statement is prepared on the connection.
	warm, ok, err := s.AcquireLease(ctx, "warm")
	if err != nil || !ok {
		t.Fatalf("AcquireLease = %v, %v", ok, err)
	}
	if err := warm.Release(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	if _, ok, err := s.AcquireLease(running, "work"); ok || err == nil || running.Err() == nil {
		t.Fatalf("AcquireLease of a process that stops = %v, %v (stopped: %v); want an error of a stopped process", ok, err, running.Err())
	}
	// The process that takes its place has the lease at once.
	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_leases WHERE name = 'work'`).Scan(&stored); err != nil || stored != 0 {
		t.Fatalf("%d leases left behind, %v; want none", stored, err)
	}
	other := postgres.New(pool)
	held, ok, err := other.AcquireLease(ctx, "work")
	if err != nil || !ok {
		t.Fatalf("the next process's AcquireLease = %v, %v; want the lease", ok, err)
	}
	_ = held.Release(ctx)
}

// stoppedBeforeAnswer is a connection whose process stops, once it is
// armed, a moment after PostgreSQL had the time to run what was written;
// the answer comes all the same.
type stoppedBeforeAnswer struct {
	net.Conn
	armed *atomic.Bool
	gone  context.CancelFunc
}

func (c stoppedBeforeAnswer) Read(b []byte) (int, error) {
	if c.armed.CompareAndSwap(true, false) {
		time.Sleep(100 * time.Millisecond)
		c.gone()
	}
	return c.Conn.Read(b)
}

// A process that stops while PostgreSQL takes a lease for it has the answer
// all the same, and gives the lease back: the statement is not cut short
// with its caller, which would leave a lease nobody knows of.
func TestALeaseTakenAsItsProcessStopsIsGivenBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	var armed atomic.Bool
	running, stop := context.WithCancel(ctx)
	defer stop()
	dial := (&net.Dialer{}).DialContext
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return stoppedBeforeAnswer{conn, &armed, stop}, nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	warm, ok, err := s.AcquireLease(ctx, "warm")
	if err != nil || !ok {
		t.Fatalf("AcquireLease = %v, %v", ok, err)
	}
	if err := warm.Release(ctx); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	if _, ok, err := s.AcquireLease(running, "work"); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("AcquireLease of a process that stops = %v, %v; want it refused as the process stopped", ok, err)
	}
	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_leases WHERE name = 'work'`).Scan(&stored); err != nil || stored != 0 {
		t.Fatalf("%d leases left behind, %v; want none", stored, err)
	}
}
