package postgres_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store/postgres"
)

// conflict fails an attempt of a deletion that has its snapshot.
func (b *busyShard) conflict(deletion *pgx.Conn) {
	unhurried(b.t, deletion, func() {
		if _, err := b.pool.Exec(b.t.Context(), `UPDATE urdr_grants SET issued_at=clock_timestamp() WHERE name='mail'`); err != nil {
			b.t.Error(err)
		}
	})
}

// hold starts a transaction that keeps a lock until the test ends it.
func (b *busyShard) hold(lock string) pgx.Tx {
	b.t.Helper()
	tx, err := b.pool.Begin(b.t.Context())
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := tx.Exec(b.t.Context(), lock); err != nil {
		b.t.Fatal(err)
	}
	return tx
}

// goesOn expects that other work on the Cell ends although the deletion has not.
func (b *busyShard) goesOn() {
	soon, cancel := context.WithTimeout(b.t.Context(), 10*time.Second)
	defer cancel()
	for name, work := range map[string]func() error{
		"append": func() error {
			_, err := b.CommitDecision(soon, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "other", Command: "add", CommandId: "1", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
			return err
		},
		"new subscriber": func() error {
			_, err := b.StartSubscriber(soon, v.StartSubscriberRequest_builder{Subscriber: "index", FromNow: new(true)}.Build())
			return err
		},
		"step": func() error { return b.step(soon, "other", "good") },
	} {
		if err := work(); err != nil {
			b.t.Errorf("%s: %v", name, err)
		}
	}
}

// route forwards connections to PostgreSQL until it is lost. Then it drops
// everything and closes nothing, as when the host of a process disappears.
type route struct{ lost chan struct{} }

func (r route) isLost() bool {
	select {
	case <-r.lost:
		return true
	default:
		return false
	}
}

func (r route) forward(to, from net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if r.isLost() {
			_, _ = io.Copy(io.Discard, from)
			return
		}
		if n > 0 {
			_, _ = to.Write(buf[:n])
		}
		if err != nil {
			_ = to.Close()
			return
		}
	}
}

// through makes the deletion reach PostgreSQL over the returned route.
func (b *busyShard) through() route {
	b.t.Helper()
	r := route{make(chan struct{})}
	target := b.pool.Config().ConnConfig
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			if r.isLost() {
				_ = client.Close() // A request to cancel arrives no more either.
				continue
			}
			b.t.Cleanup(func() { _ = client.Close() })
			server, err := net.Dial("tcp", net.JoinHostPort(target.Host, strconv.Itoa(int(target.Port))))
			if err != nil {
				b.t.Error(err)
				return
			}
			b.t.Cleanup(func() { _ = server.Close() })
			go r.forward(server, client)
			go r.forward(client, server)
		}
	}()
	cfg := b.pool.Config()
	cfg.ConnConfig.Port = uint16(l.Addr().(*net.TCPAddr).Port)
	cfg.ConnConfig.Tracer = b.steps
	pool, err := pgxpool.NewWithConfig(b.t.Context(), cfg)
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(pool.Close)
	if b.deleter, err = postgres.NewCell(b.t.Context(), pool, postgres.WithShards(1)); err != nil {
		b.t.Fatal(err)
	}
	b.steps.attempts = 0
	return r
}

// The host of a deletion disappears without closing its connection. PostgreSQL
// alone has to notice, or all writers would wait until TCP gives up.
func TestALostDeletionReleasesItsLocks(t *testing.T) {
	t.Parallel()
	loseLane := func(in int) func(*busyShard, route) {
		return func(b *busyShard, r route) {
			b.steps.changed = func(attempt int, _ *pgx.Conn) {
				if attempt == in {
					close(r.lost)
				}
			}
		}
	}
	loseLaneAfterATimeout := func(b *busyShard, r route) {
		b.hold(`LOCK TABLE urdr_streams IN SHARE UPDATE EXCLUSIVE MODE`)
		b.steps.read = func(attempt int, conn *pgx.Conn) {
			if attempt == 1 {
				b.conflict(conn)
			}
		}
		loseLane(3)(b, r)
	}
	for name, tc := range map[string]struct {
		lose     func(*busyShard, route)
		attempts int
		next     func(*busyShard)
		// waits tells that the deletion is lost during a wait, which has to be seen.
		waits bool
	}{
		"while it has the locks": {attempts: 2, next: (*busyShard).delivers, lose: func(b *busyShard, r route) {
			b.steps.read = func(attempt int, conn *pgx.Conn) {
				if attempt == 1 {
					b.conflict(conn)
					return
				}
				close(r.lost)
			}
		}},
		"while it waits for the locks": {attempts: 2, next: (*busyShard).delivers, waits: true, lose: func(b *busyShard, r route) {
			worker := b.hold(`LOCK TABLE urdr_grants IN SHARE UPDATE EXCLUSIVE MODE`)
			b.steps.read = func(attempt int, conn *pgx.Conn) {
				if attempt == 1 {
					b.conflict(conn)
					b.pending.Go(func() {
						if b.sawWaiter(worker.Conn(), b.ended) {
							close(r.lost)
						}
					})
				}
			}
		}},
		"with a lane in its first attempt, before a delivery": {lose: loseLane(1), attempts: 1, next: (*busyShard).delivers},
		"with a lane in its first attempt, before a deletion": {lose: loseLane(1), attempts: 1, next: (*busyShard).deletes},
		"with a lane after a lock timeout, before a delivery": {lose: loseLaneAfterATimeout, attempts: 3, next: (*busyShard).delivers},
		"with a lane after a lock timeout, before a deletion": {lose: loseLaneAfterATimeout, attempts: 3, next: (*busyShard).deletes},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			untilSeen(t, func(t *testing.T) bool {
				b := newBusyShard(t)
				r := b.through()
				tc.lose(b, r)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- b.removeWithin(ctx, "mail") }()
				select {
				case <-r.lost:
				case err := <-done:
					if tc.waits && err == nil {
						return false
					}
					t.Fatal("the deletion ended before it was lost:", err)
				}
				b.goesOn()
				tc.next(b)
				cancel()
				err := <-done
				if tc.waits && b.steps.attempts > tc.attempts {
					return false
				}
				if !errors.Is(err, context.Canceled) || b.steps.attempts != tc.attempts {
					t.Fatalf("deletion = %v after %d attempts, want attempt %d to be lost", err, b.steps.attempts, tc.attempts)
				}
				return true
			})
		})
	}
}

// delivers expects that mail gets events of the shard again, and that a lost
// deletion has left nothing behind.
func (b *busyShard) delivers() {
	b.t.Helper()
	soon, cancel := context.WithTimeout(b.t.Context(), 10*time.Second)
	defer cancel()
	// A grant passes over a locked lane, so wait for the lock itself.
	if _, err := b.pool.Exec(soon, `SELECT FROM urdr_grants WHERE name='mail' FOR UPDATE`); err != nil {
		b.t.Error("the lane stays locked:", err)
		return
	}
	d, err := b.PullDelivery(soon, v.PullDeliveryRequest_builder{Subscriber: "mail", MaxParked: 1}.Build())
	if err != nil || d.GetGrant().GetGrantId() == "" {
		b.t.Errorf("delivery = %v, %v, want a grant", d, err)
	}
	b.holds(1, 1)
}

// deletes expects that another process can repeat a lost deletion.
func (b *busyShard) deletes() {
	b.t.Helper()
	soon, cancel := context.WithTimeout(b.t.Context(), 10*time.Second)
	defer cancel()
	if _, err := b.DeleteStream(soon, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "bad", IgnoredSubscribers: []string{"mail"}}.Build()); err != nil {
		b.t.Error("repeated deletion:", err)
		return
	}
	b.holds(0, 0)
}

// The tests that run a deletion in a goroutine get a result even if it ends
// before the step they wait for.
func TestADeletionWithoutItsStepIsReported(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.steps.read = func(int, *pgx.Conn) {}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan error)
	go func() {
		defer close(done) // Also if the goroutine ends without a result.
		done <- b.removeWithin(ctx, "mail")
	}()
	if err := <-done; err == nil || errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "no step ran") {
		t.Fatalf("deletion = %v, want a report that no step ran", err)
	}
	b.holds(1, 1)
}

// VACUUM, ANALYZE and CREATE INDEX CONCURRENTLY take a lock that a deletion
// waits for and appends do not. The work behind the deletion goes on.
func TestWorkGoesOnWhileADeletionWaits(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"urdr_grants", "urdr_cell_state", "urdr_streams"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			vacuum := b.hold(`LOCK TABLE ` + table + ` IN SHARE UPDATE EXCLUSIVE MODE`)
			var over bool
			var mu sync.Mutex
			b.steps.read = func(_ int, conn *pgx.Conn) {
				mu.Lock()
				defer mu.Unlock()
				if !over {
					b.conflict(conn)
				}
			}
			b.pending.Go(func() {
				if !b.awaitWaiter(vacuum.Conn()) {
					return
				}
				b.goesOn()
				mu.Lock()
				defer mu.Unlock()
				over = true
				if err := vacuum.Rollback(t.Context()); err != nil {
					t.Error(err)
				}
			})
			if err := b.remove("mail"); err != nil || b.steps.attempts < 3 {
				t.Fatalf("deletion = %v after %d attempts, want success after a lock timeout", err, b.steps.attempts)
			}
			b.holds(0, 0)
		})
	}
}

// A deletion needs no table lock when nothing conflicts with it, so it does not
// have to wait for the end of the maintenance.
func TestADeletionFinishesDuringMaintenance(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.hold(`LOCK TABLE urdr_streams IN SHARE UPDATE EXCLUSIVE MODE`)
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			b.conflict(conn)
		}
	}
	if err := b.remove("mail"); err != nil || b.steps.attempts != 3 {
		t.Fatalf("deletion = %v after %d attempts, want success after 3", err, b.steps.attempts)
	}
	b.holds(0, 0)
}

// The deletion gives up after a bounded number of attempts and says that it
// changed nothing.
func TestADeletionGivesUpWaiting(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.hold(`LOCK TABLE urdr_streams IN SHARE UPDATE EXCLUSIVE MODE`)
	b.limit("lock_timeout", "10ms")
	b.steps.read = func(_ int, conn *pgx.Conn) { b.conflict(conn) }
	if err := b.remove("mail"); connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "not deleted") || b.steps.attempts != 20 {
		t.Fatalf("deletion = %v after %d attempts, want Unavailable after 20", err, b.steps.attempts)
	}
	b.holds(1, 1)
}

// Only the wait for the tables is repeated. Any other lock also ends a wait of
// the deletion, which holds up the whole Cell by then, but it fails the call.
func TestADeletionDoesNotRepeatAnotherLockTimeout(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.hold(`LOCK TABLE urdr_snapshots IN SHARE MODE`)
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			b.conflict(conn)
			return
		}
		b.pending.Go(b.goesOn)
	}
	if err := b.remove("mail"); connect.CodeOf(err) != connect.CodeUnavailable || strings.Contains(err.Error(), "not deleted") || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d attempts, want Unavailable after 2", err, b.steps.attempts)
	}
	b.holds(1, 1)
}

// limit makes the deletion connect with a setting.
func (b *busyShard) limit(settings ...string) *pgxpool.Pool {
	b.t.Helper()
	pool := another(b.t, b.pool, b.steps, settings...)
	var err error
	if b.deleter, err = postgres.NewCell(b.t.Context(), pool, postgres.WithShards(1)); err != nil {
		b.t.Fatal(err)
	}
	b.steps.attempts = 0
	return pool
}

// A deletion limits its waits in its own transactions, and no less than the
// application does.
func TestADeletionKeepsStricterLimits(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ lock, idle, wantLock, wantIdle string }{
		"none":     {"0", "0", "300ms", "2s"},
		"longer":   {"1min", "1h", "300ms", "2s"},
		"stricter": {"250ms", "1500ms", "250ms", "1500ms"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			pool := b.limit("lock_timeout", tc.lock, "idle_in_transaction_session_timeout", tc.idle)
			read := func(conn *pgx.Conn) (lock, idle string) {
				t.Helper()
				for setting, to := range map[string]*string{"lock_timeout": &lock, "idle_in_transaction_session_timeout": &idle} {
					results, err := conn.PgConn().Exec(t.Context(), "SHOW "+setting).ReadAll()
					if err != nil {
						t.Error(err)
						return
					}
					*to = string(results[0].Rows[0][0])
				}
				return lock, idle
			}
			var locks, idles []string
			b.steps.read = func(attempt int, conn *pgx.Conn) {
				if attempt == 1 {
					b.conflict(conn)
				}
				lock, idle := read(conn)
				locks, idles = append(locks, lock), append(idles, idle)
			}
			if err := b.remove("mail"); err != nil || len(locks) != 2 {
				t.Fatalf("deletion = %v after %d attempts, want success after 2", err, len(locks))
			}
			conn, err := pool.Acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			lock, idle := read(conn.Conn())
			if lock != tc.lock || idle != tc.idle {
				t.Errorf("limits %s and %s after the deletion, want %s and %s", lock, idle, tc.lock, tc.idle)
			}
			if locks[0] != tc.lock || idles[0] != tc.wantIdle {
				t.Errorf("limits %s and %s in the first attempt, want %s and %s", locks[0], idles[0], tc.lock, tc.wantIdle)
			}
			if locks[1] != tc.wantLock || idles[1] != tc.wantIdle {
				t.Errorf("limits %s and %s with the locks, want %s and %s", locks[1], idles[1], tc.wantLock, tc.wantIdle)
			}
		})
	}
}

// The limit costs a deletion no statement of its own. Other transactions do not
// have it, also on the connection that a deletion has used.
func TestOnlyADeletionLimitsItsIdleTime(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	change := func(key string) (limit string, pid uint32) {
		t.Helper()
		b.steps.changed = func(_ int, conn *pgx.Conn) {
			results, err := conn.PgConn().Exec(t.Context(), "SHOW idle_in_transaction_session_timeout").ReadAll()
			if err != nil {
				t.Error(err)
				return
			}
			limit, pid = string(results[0].Rows[0][0]), conn.PgConn().PID()
		}
		if _, err := b.deleter.ApplyState(t.Context(), v.ApplyStateRequest_builder{Changes: []*v.StateChange{cellstate.Put(key, "x", 0)}}.Build()); err != nil {
			t.Fatal(err)
		}
		b.steps.changed = nil
		return limit, pid
	}
	limit, pid := change("before")
	b.steps.sent = nil
	if err := b.remove("mail"); err != nil || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d transactions, want success in the 2nd", err, b.steps.attempts)
	}
	if sent := b.steps.sent; len(sent) < 2 || !strings.HasPrefix(sent[0], "BEGIN") || !strings.Contains(sent[1], "MAX(seq)") {
		t.Errorf("the deletion starts with %q, want BEGIN and its first read", sent)
	}
	after, same := change("after")
	if pid != same {
		t.Fatal("the deletion used another connection")
	}
	if limit != "0" || after != "0" {
		t.Errorf("a change of state has the limit %s before the deletion and %s after it, want none", limit, after)
	}
}

// firstLock runs a function once, after the first statement of a transaction
// that leaves it with a lock on a table that a deletion locks.
type firstLock struct {
	deadlocks
	t    *testing.T
	pool *pgxpool.Pool
	run  func(*pgx.Conn)
}

func (f *firstLock) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryEndData) {
	f.deadlocks.TraceQueryEnd(ctx, conn, q)
	f.after(conn)
}

func (f *firstLock) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, b pgx.TraceBatchEndData) {
	f.deadlocks.TraceBatchEnd(ctx, conn, b)
	f.after(conn)
}

func (f *firstLock) after(conn *pgx.Conn) {
	if f.run == nil {
		return
	}
	var locked bool
	err := f.pool.QueryRow(context.Background(), `SELECT EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND mode IN ('RowShareLock','RowExclusiveLock')
 AND relation IN ('urdr_grants'::regclass,'urdr_cell_state'::regclass,'urdr_streams'::regclass))`, conn.PgConn().PID()).Scan(&locked)
	if err == nil && locked {
		run := f.run
		f.run = nil
		unhurried(f.t, conn, func() { run(conn) })
	}
}

// tableWriter is work that writes several of the tables that a deletion locks.
type tableWriter struct {
	prepare func(*busyShard) error
	other   func(*busyShard, urdr.Cell) error
}

func tableWriters() map[string]tableWriter {
	claiming := func(namespace string) *v.EmissionContract {
		cart := v.EmissionType_builder{StreamType: "cart", EventUnion: "test.Event", Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build()
		if namespace != "" {
			cart.SetClaims([]*v.ClaimRule{v.ClaimRule_builder{Namespace: namespace, Version: "1"}.Build()})
		}
		return v.EmissionContract_builder{Types: []*v.EmissionType{cart}}.Build()
	}
	contract := v.GroupContract_builder{Handlers: []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "test.Event", Cases: []string{"added"}, ProcessingId: "carts"}.Build()}}.Build()
	remove := func(id string) func(*busyShard, urdr.Cell) error {
		return func(b *busyShard, c urdr.Cell) error {
			_, err := c.DeleteStream(b.t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id, IgnoredSubscribers: []string{"mail"}}.Build())
			return err
		}
	}
	return map[string]tableWriter{
		"the emission contract grows": {
			other: func(b *busyShard, c urdr.Cell) error {
				_, err := c.ExtendEmission(b.t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: c.Epoch(), Declared: claiming("")}.Build())
				if cellatomic.IsRestored(err) {
					return nil // The restore came between its two transactions.
				}
				return err
			},
		},
		"an emission change rebuilds the claims": {
			prepare: func(b *busyShard) error {
				_, err := b.ExtendEmission(b.t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: b.Epoch(), Declared: claiming("")}.Build())
				if err != nil {
					return err
				}
				_, err = b.BeginEmissionChange(b.t.Context(), v.BeginEmissionChangeRequest_builder{SourceEpoch: b.Epoch(), OperationId: "claims", Declared: claiming("carts")}.Build())
				return err
			},
			other: func(b *busyShard, c urdr.Cell) error {
				_, err := c.RebuildClaims(b.t.Context(), v.RebuildClaimsRequest_builder{
					Stage:  v.EmissionStage_builder{SourceEpoch: c.Epoch(), OperationId: "claims", Number: 1}.Build(),
					Claims: []*v.StreamClaims{v.StreamClaims_builder{StreamType: "cart", StreamId: "good", Namespace: "carts", Values: []string{"good"}}.Build()},
					Done:   true,
				}.Build())
				return err
			},
		},
		"a worker parks an event": {
			other: func(b *busyShard, c urdr.Cell) error {
				d, err := b.PullDelivery(b.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail", MaxParked: 2}.Build())
				if err != nil {
					return err
				}
				pos := d.GetGrant().GetRecords()[0].GetPosition()
				_, err = c.Ack(b.t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), ThroughPosition: pos, Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: pos, Error: "no address"}.Build()}}.Build())
				return err
			},
		},
		"an operator pauses a subscriber": {
			other: func(b *busyShard, c urdr.Cell) error {
				_, err := c.PauseSubscriber(b.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: true}.Build())
				return err
			},
		},
		"a group registers": {
			other: func(b *busyShard, c urdr.Cell) error {
				_, err := c.StartSubscriber(b.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "carts", FromNow: new(true), Contract: contract}.Build())
				return err
			},
		},
		"another deletion ends a parked stream": {
			prepare: func(b *busyShard) error { return b.park("worse") },
			other:   remove("worse"),
		},
		"another deletion collects steps": {
			prepare: func(b *busyShard) error { return errors.Join(b.add("done", 1), b.step(b.t.Context(), "other", "done")) },
			other:   remove("done"),
		},
	}
}

// run opens a Cell for the work and calls locked while the work has its first
// table lock. It reports a deadlock of the work as an error.
func (w tableWriter) run(b *busyShard, locked func(*pgx.Conn)) {
	first := &firstLock{t: b.t, pool: b.pool}
	c, err := postgres.NewCell(b.t.Context(), another(b.t, b.pool, first), postgres.WithShards(1))
	if err != nil {
		b.t.Error(err)
		return
	}
	first.run = locked
	if err := w.other(b, c); err != nil {
		b.t.Error(err)
	}
	if first.run != nil {
		b.t.Error("no statement took a lock")
	}
	if n := first.n.Load(); n != 0 {
		b.t.Errorf("%d deadlocks, want none", n)
	}
}

// Every transaction takes the tables that a deletion locks in the same order.
// Each one here has its first when the deletion asks for all of them.
func TestADeletionLocksInOneOrder(t *testing.T) {
	t.Parallel()
	for name, w := range tableWriters() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			untilSeen(t, func(t *testing.T) bool { return meetsADeletion(t, w) })
		})
	}
}

// meetsADeletion lets w take its first table while a deletion asks for all.
func meetsADeletion(t *testing.T, w tableWriter) bool {
	b := newBusyShard(t)
	if w.prepare != nil {
		if err := w.prepare(b); err != nil {
			t.Fatal(err)
		}
	}
	seen := false
	ready, start, gaveUp := make(chan struct{}), make(chan struct{}), make(chan struct{})
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			b.conflict(conn)
		}
	}
	b.steps.begin = func(attempt int, _ *pgx.Conn) {
		switch attempt {
		case 2:
			close(ready)
			<-start
		case 3:
			close(gaveUp)
		}
	}
	b.pending.Go(func() {
		let := sync.OnceFunc(func() { close(start) })
		defer let()
		select {
		case <-ready:
		case <-b.ended:
			t.Error("the deletion ended in its first attempt")
			return
		}
		w.run(b, func(conn *pgx.Conn) {
			let()
			seen = b.sawWaiter(conn, gaveUp)
		})
	})
	if err := b.remove("mail"); err != nil {
		t.Error("deletion:", err)
	}
	if n := b.steps.n.Load(); n != 0 {
		t.Errorf("%d deadlocks, want none", n)
	}
	return seen
}

// park gives a stream one event, which mail fails.
func (b *busyShard) park(id string) error {
	if err := b.add(id, 1); err != nil {
		return err
	}
	for {
		d, err := b.PullDelivery(b.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail", MaxParked: 2}.Build())
		if err != nil {
			return err
		}
		if d.GetGrant().GetGrantId() == "" {
			continue
		}
		r := v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}
		for _, rec := range d.GetGrant().GetRecords() {
			if s := rec.GetStreamId(); s == id || s == "bad" {
				r.Park = append(r.Park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no address"}.Build())
			}
		}
		if _, err := b.Ack(b.t.Context(), r.Build()); err != nil {
			return err
		}
		if b.progress("mail").Parked == 2 {
			return nil
		}
	}
}
