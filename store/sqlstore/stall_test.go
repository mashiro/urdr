package sqlstore_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/mysql/mysqltest"
	"github.com/mashiro/urdr/postgres"
	"github.com/mashiro/urdr/postgres/pgtest"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlstore"
)

// network makes the connection that takes the sequencer's lock hang when
// told to, as one whose other end went away without closing it: what is
// written to it is never answered.
type network struct {
	hung     atomic.Bool
	released chan struct{}
	mu       sync.Mutex
	// left are the connections closed while they hung, which the server
	// takes for alive.
	left []net.Conn
}

func newNetwork() *network { return &network{released: make(chan struct{})} }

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
	// sequencer is whether the statement taking the sequencer's lock was
	// written to the connection.
	sequencer atomic.Bool

	once     sync.Once
	closed   chan struct{}
	mu       sync.Mutex
	deadline time.Time
	changed  chan struct{}
}

func (c *hangingConn) hangs() bool { return c.sequencer.Load() && c.network.hung.Load() }

func (c *hangingConn) Write(b []byte) (int, error) {
	// Not the connections that try for the lock afterwards.
	if !c.network.hung.Load() && bytes.Contains(b, []byte("urdr:sequencer")) {
		c.sequencer.Store(true)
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

// eachNetwork runs the test on every dialect, with a Store whose
// connections are the network's.
func eachNetwork(t *testing.T, test func(t *testing.T, s *sqlstore.Store, n *network)) {
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
		t.Cleanup(n.release)
		pool := pgtest.Pool(t, pgtest.MaxConns(16), func(cfg *pgxpool.Config) {
			cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				return n.dial((&net.Dialer{}).DialContext(ctx, network, addr))
			}
		})
		db := stdlib.OpenDBFromPool(pool)
		t.Cleanup(func() { _ = db.Close() })
		test(t, sqlstore.New(db, postgres.Dialect), n)
	})
	t.Run("mysql", func(t *testing.T) {
		t.Parallel()
		n := newNetwork()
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
		test(t, mysqltest.OpenDSN(t, cfg.FormatDSN()).Store, n)
	})
}

// A process whose sequencer's connection hangs still has its events
// sequenced: it stops leaving them to that sequencer, and gives the
// connection up.
func TestEventsAreSequencedWhenTheSequencersConnectionHangs(t *testing.T) {
	eachNetwork(t, func(t *testing.T, s *sqlstore.Store, n *network) {
		ctx := t.Context()
		if err := s.Migrate(ctx, nil); err != nil {
			t.Fatal(err)
		}
		defer n.release()
		lctx, stop := context.WithCancel(ctx)
		listening, stopped := make(chan struct{}), make(chan struct{})
		var once sync.Once
		go func() {
			defer close(stopped)
			_ = s.Listen(lctx, func(store.Notice) { once.Do(func() { close(listening) }) })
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
