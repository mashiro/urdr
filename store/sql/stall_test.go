package sql_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
)

// network makes the connection on which a statement containing its mark
// was last written (the one that took the sequencer's lock, unless
// another mark is set) hang when told to, as one whose other end went
// away without closing it: what is written to it is never answered.
// Only that one hangs: one that wrote the mark before, and went back to
// the pool, goes on working, as the process's other connections do.
type network struct {
	mark string
	// last is the connection on which the mark was last written before
	// the network hung.
	last atomic.Pointer[hangingConn]
	// silent is whether what is written to a connection that hangs does
	// not get to the other end either, so that the server hears nothing
	// more of its client, not even that it closes the connection.
	silent bool
	hung   atomic.Bool
	// trap makes the next connection on which the mark is written hang
	// from that statement on: the server runs it, and its answer does
	// not arrive.
	trap     atomic.Bool
	released chan struct{}
	mu       sync.Mutex
	// left are the connections closed while they hung, which the server
	// takes for alive.
	left []net.Conn
}

func newNetwork() *network { return &network{mark: "urdr:sequencer", released: make(chan struct{})} }

// dial wraps a connection of the network.
func (n *network) dial(conn net.Conn, err error) (net.Conn, error) {
	if err != nil {
		return nil, err
	}
	return &hangingConn{Conn: conn, network: n, closed: make(chan struct{}), changed: make(chan struct{})}, nil
}

// release ends the hanging, and closes the connections it left open.
func (n *network) release() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.hung.Swap(false) {
		return
	}
	close(n.released)
	for _, conn := range n.left {
		_ = conn.Close()
	}
}

type hangingConn struct {
	net.Conn
	network *network

	once     sync.Once
	closed   chan struct{}
	mu       sync.Mutex
	deadline time.Time
	changed  chan struct{}
}

func (c *hangingConn) hangs() bool { return c.network.hung.Load() && c.network.last.Load() == c }

func (c *hangingConn) Write(b []byte) (int, error) {
	if c.network.silent && c.hangs() {
		return len(b), nil
	}
	// Not the connections that write the mark once one hangs.
	if !c.network.hung.Load() && bytes.Contains(b, []byte(c.network.mark)) {
		c.network.last.Store(c)
		if c.network.trap.Swap(false) {
			c.network.hung.Store(true)
		}
	}
	return c.Conn.Write(b)
}

func (c *hangingConn) Read(b []byte) (int, error) {
	for c.hangs() {
		c.mu.Lock()
		deadline, changed := c.deadline, c.changed
		c.mu.Unlock()
		var due <-chan time.Time
		if !deadline.IsZero() {
			due = time.After(time.Until(deadline))
		}
		select {
		case <-c.closed:
			return 0, net.ErrClosed
		case <-due:
			return 0, os.ErrDeadlineExceeded
		case <-changed:
		case <-c.network.released:
		}
	}
	return c.Conn.Read(b)
}

func (c *hangingConn) setDeadline(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *hangingConn) SetDeadline(t time.Time) error {
	c.setDeadline(t)
	return c.Conn.SetDeadline(t)
}

func (c *hangingConn) SetReadDeadline(t time.Time) error {
	c.setDeadline(t)
	return c.Conn.SetReadDeadline(t)
}

// Close leaves a connection that hangs open at the other end, where the
// session goes on holding its lock.
func (c *hangingConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	c.network.mu.Lock()
	defer c.network.mu.Unlock()
	if c.hangs() {
		c.network.left = append(c.network.left, c.Conn)
		return nil
	}
	return c.Conn.Close()
}

// postgresNetwork is a Store on a new PostgreSQL database whose
// connections are the network's.
func postgresNetwork(t *testing.T, n *network, opts ...postgrestest.Option) *urdrsql.Store {
	t.Cleanup(n.release)
	pool := postgrestest.Pool(t, append([]postgrestest.Option{postgrestest.MaxConns(16), func(cfg *pgxpool.Config) {
		cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return n.dial((&net.Dialer{}).DialContext(ctx, network, addr))
		}
	}}, opts...)...)
	db := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { _ = db.Close() })
	return urdrsql.New(db, postgres.Dialect)
}

// mysqlNetwork is a Store on a new MySQL database whose connections are
// the network's.
func mysqlNetwork(t *testing.T, n *network) *urdrsql.Store {
	t.Cleanup(n.release)
	cfg, err := driver.ParseDSN(mysqltest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	via, name := cfg.Net, "hanging-"+hex.EncodeToString(b)
	driver.RegisterDialContext(name, func(ctx context.Context, addr string) (net.Conn, error) {
		return n.dial((&net.Dialer{}).DialContext(ctx, via, addr))
	})
	t.Cleanup(func() { driver.DeregisterDialContext(name) })
	cfg.Net = name
	return mysqltest.OpenDSN(t, cfg.FormatDSN()).Store
}

// bounded is the context of a test of a network that hangs, with a
// deadline: a statement of the test's own that waits on a connection
// that hangs fails the test, rather than holding it until the test
// binary's timeout.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// eachNetwork runs the test on every dialect, with a Store whose
// connections are the network's.
func eachNetwork(t *testing.T, test func(t *testing.T, s *urdrsql.Store, n *network)) {
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
		test(t, postgresNetwork(t, n), n)
	})
	t.Run("mysql", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
		test(t, mysqlNetwork(t, n), n)
	})
}

// A process whose sequencer's connection hangs still has its events
// sequenced: it stops leaving them to that sequencer, and gives the
// connection up.
func TestEventsAreSequencedWhenTheSequencersConnectionHangs(t *testing.T) {
	eachNetwork(t, func(t *testing.T, s *urdrsql.Store, n *network) {
		ctx := bounded(t)
		if err := s.Migrate(ctx, nil); err != nil {
			t.Fatal(err)
		}
		defer n.release()
		lctx, stop := context.WithCancel(ctx)
		listening, stopped := make(chan struct{}), make(chan struct{})
		var once sync.Once
		go func() {
			defer close(stopped)
			_ = s.Listen(lctx, func(coord.Notice) { once.Do(func() { close(listening) }) })
		}()
		defer func() {
			stop()
			<-stopped
		}()
		<-listening
		unsequenced := func() (n int) {
			t.Helper()
			if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM urdr_events WHERE seq IS NULL`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		sequenced := func(within time.Duration) bool {
			for deadline := time.Now().Add(within); unsequenced() > 0; {
				if time.Now().After(deadline) {
					return false
				}
				time.Sleep(10 * time.Millisecond)
			}
			return true
		}
		// The process's own sequencer numbers its events, well before
		// the process would do so itself.
		for i := range uint64(20) {
			appendOne(t, s, "before", i)
			if !sequenced(10 * time.Second) {
				t.Fatal("the event was not sequenced")
			}
		}

		n.hung.Store(true)
		// Its next look for events hangs.
		time.Sleep(200 * time.Millisecond)
		appendOne(t, s, "during", 0)
		if !sequenced(20 * time.Second) {
			t.Fatal("the event appended while the sequencer's connection hung was not sequenced")
		}
		// And those after it, soon.
		start := time.Now()
		appendOne(t, s, "during", 1)
		if !sequenced(20*time.Second) || time.Since(start) > 3*time.Second {
			t.Fatalf("the next event was sequenced after %v", time.Since(start))
		}
		if got := readAll(t, s, 0); len(got) != 22 {
			t.Fatalf("the log has %d events, want 22", len(got))
		}
	})
}

// A process that goes away, without its connection being closed, while
// its sequencer holds the row of urdr_log does not keep the events from
// being sequenced for long: the database ends its session, which
// releases the row.
func TestEventsAreSequencedAfterASequencerWentAwayHoldingTheLog(t *testing.T) {
	const mark = "FROM urdr_log WHERE id = 1 FOR UPDATE"
	test := func(t *testing.T, s *urdrsql.Store, n *network) {
		ctx := bounded(t)
		if err := s.Migrate(ctx, nil); err != nil {
			t.Fatal(err)
		}
		defer n.release()
		unsequenced := func() (n int) {
			t.Helper()
			if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM urdr_events WHERE seq IS NULL`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		appendOne(t, s, "before", 0)
		if n := unsequenced(); n != 0 {
			t.Fatalf("%d events are not sequenced", n)
		}
		// The sequencer locks the row, and is not heard of again: its
		// session, at the server, is one whose client is idle.
		n.trap.Store(true)
		start := time.Now()
		appendOne(t, s, "during", 0)
		if !n.hung.Load() || unsequenced() != 1 {
			t.Fatalf("the sequencer did not go away holding the row: %d events are not sequenced", unsequenced())
		}
		// What the process, or any other, appends from then on is
		// sequenced once the row is free again.
		for i := uint64(1); unsequenced() > 0; i++ {
			if time.Since(start) > 50*time.Second {
				t.Fatalf("%d events are still not sequenced after %v", unsequenced(), time.Since(start))
			}
			appendOne(t, s, "during", i)
		}
		t.Logf("sequenced again after %v", time.Since(start))
	}
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
		n.mark, n.silent = mark, true
		// Each statement is written whole, with its text, every time.
		test(t, postgresNetwork(t, n, func(cfg *pgxpool.Config) {
			cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
		}), n)
	})
	t.Run("mysql", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
		n.mark, n.silent = mark, true
		test(t, mysqlNetwork(t, n), n)
	})
}

// A process that goes away, without its connection being closed, while
// it rebuilds a projection does not keep the projection from being
// rebuilt for long: the database ends the session that holds the lock
// of its rebuilds.
func TestAProjectionIsRebuiltAfterARebuildWentAway(t *testing.T) {
	t.Parallel()
	ctx := bounded(t)
	n := newNetwork()
	n.mark, n.silent = "urdr:rebuild:ledger", true
	s := mysqlNetwork(t, n)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	defer n.release()
	reset := func(ctx context.Context, tx *sql.Tx) error {
		for _, stmt := range []string{`DROP TABLE IF EXISTS ledger`, `CREATE TABLE ledger (position BIGINT PRIMARY KEY)`} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	}
	if err := s.Reset(ctx, "ledger", []string{"ledger"}, reset); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `INSERT INTO ledger (position) VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	// The connection that holds the lock hangs while the tables are
	// built: the rebuild cannot put them in place.
	var start time.Time
	err := s.Reset(ctx, "ledger", []string{"ledger"}, func(ctx context.Context, tx *sql.Tx) error {
		n.hung.Store(true)
		start = time.Now()
		return reset(ctx, tx)
	})
	if err == nil {
		t.Fatal("Reset reported no error with the connection of its lock hanging")
	}
	var rows int
	if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM ledger`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("the ledger has %d rows, %v; want it as it was", rows, err)
	}
	// Its session still holds the lock, until the database ends it.
	rctx, cancel := context.WithTimeout(ctx, time.Until(start.Add(50*time.Second)))
	defer cancel()
	if err := s.Reset(rctx, "ledger", []string{"ledger"}, reset); err != nil {
		t.Fatalf("the next Reset, %v after the first one's connection hung: %v", time.Since(start), err)
	}
	t.Logf("rebuilt again after %v", time.Since(start))
	if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM ledger`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the ledger has %d rows, %v; want the new, empty one", rows, err)
	}
}
