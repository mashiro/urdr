package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store/postgres"
)

// deadlocks counts the transactions that PostgreSQL ends to break a deadlock.
type deadlocks struct{ n atomic.Int64 }

func (d *deadlocks) note(err error) {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "40P01" {
		d.n.Add(1)
	}
}

func (*deadlocks) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, tracedSQL{}, q.SQL)
}
func (d *deadlocks) TraceQueryEnd(_ context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	d.note(q.Err)
}
func (*deadlocks) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}
func (*deadlocks) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (d *deadlocks) TraceBatchEnd(_ context.Context, _ *pgx.Conn, b pgx.TraceBatchEndData) {
	d.note(b.Err)
}

type tracedSQL struct{}

// another opens a pool to the database of pool. Its sessions look for a
// deadlock as soon as they wait, before any limit on the wait ends it.
func another(t *testing.T, pool *pgxpool.Pool, tracer pgx.QueryTracer, settings ...string) *pgxpool.Pool {
	t.Helper()
	cfg := pool.Config()
	cfg.ConnConfig.Tracer = tracer
	cfg.ConnConfig.RuntimeParams["deadlock_timeout"] = "1ms"
	for i := 0; i < len(settings); i += 2 {
		cfg.ConnConfig.RuntimeParams[settings[i]] = settings[i+1]
	}
	out, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(out.Close)
	return out
}

// deletionSteps runs other work at fixed points of each attempt of a deletion.
type deletionSteps struct {
	deadlocks
	attempts int
	// ran counts the steps. A query that no longer matches runs none.
	ran int
	// begin runs before an attempt starts, read once it knows the last event
	// and changed after a batch of changes.
	begin, read, changed func(attempt int, conn *pgx.Conn)
	// sent has the SQL of each query, without batches.
	sent []string
}

func (d *deletionSteps) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	d.sent = append(d.sent, q.SQL)
	if strings.HasPrefix(q.SQL, "BEGIN") {
		if d.attempts++; d.begin != nil {
			d.ran++
			d.begin(d.attempts, conn)
		}
	}
	return d.deadlocks.TraceQueryStart(ctx, conn, q)
}

func (d *deletionSteps) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryEndData) {
	d.note(q.Err)
	if sql, _ := ctx.Value(tracedSQL{}).(string); q.Err == nil && d.read != nil && strings.Contains(sql, "MAX(seq)") {
		d.ran++
		d.read(d.attempts, conn)
	}
}

func (d *deletionSteps) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, b pgx.TraceBatchEndData) {
	d.deadlocks.TraceBatchEnd(ctx, conn, b)
	if b.Err == nil && d.changed != nil {
		d.ran++
		d.changed(d.attempts, conn)
	}
}

// busyShard is a Cell with one shard on which the subscriber mail has parked
// the stream bad, and has more events of the stream good to read than a test
// lets it handle.
type busyShard struct {
	urdr.Cell
	t        *testing.T
	pool     *pgxpool.Pool
	deleter  urdr.Cell
	steps    *deletionSteps
	versions map[string]uint64
	pending  sync.WaitGroup
	// ended is closed when the deletion returns. The next one has a new channel.
	ended chan struct{}
}

func newBusyShard(t *testing.T) *busyShard {
	t.Helper()
	steps := &deletionSteps{}
	first := tracedPool(t, nil)
	t.Cleanup(first.Close)
	traced := another(t, first, steps)
	pool := another(t, traced, nil)
	b := &busyShard{t: t, pool: pool, steps: steps, versions: map[string]uint64{}, ended: make(chan struct{})}
	for cell, p := range map[*urdr.Cell]*pgxpool.Pool{&b.Cell: pool, &b.deleter: traced} {
		var err error
		if *cell, err = postgres.NewCell(t.Context(), p, postgres.WithShards(1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "mail"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(b.add("bad", 1), b.add("good", 100)); err != nil {
		t.Fatal(err)
	}
	b.work()
	b.holds(1, 1)
	steps.attempts = 0
	return b
}

// reject records a command without events on another stream.
func (b *busyShard) reject() error {
	_, err := b.CommitDecision(b.t.Context(), v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "quiet", Command: "add", CommandId: rand.Text(), Rejection: []byte("full")}.Build())
	return err
}

// step records a step of a handler for the first event of a stream.
func (b *busyShard) step(ctx context.Context, subscriber, id string) error {
	page, err := b.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: id, Limit: 1}.Build())
	if err != nil {
		return err
	}
	pos := page.GetRecords()[0].GetPosition()
	_, err = b.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{cellstate.Put(cellstate.StepRoot(subscriber)+pos+"/"+rand.Text(), "done", 0)}}.Build())
	return err
}

func (b *busyShard) add(id string, events int) error {
	r := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: fmt.Sprint(b.versions[id]), ExpectedVersion: b.versions[id]}
	for range events {
		r.Events = append(r.Events, v.DecidedEvent_builder{EventCase: "added"}.Build())
	}
	if _, err := b.CommitDecision(b.t.Context(), r.Build()); err != nil {
		return err
	}
	b.versions[id] += uint64(events)
	return nil
}

// work handles one event of mail's next grant and fails if it is of bad.
func (b *busyShard) work() {
	d, err := b.PullDelivery(b.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail", MaxParked: 1}.Build())
	if err != nil {
		b.t.Error(err)
		return
	}
	first := d.GetGrant().GetRecords()
	if len(first) == 0 {
		return // The deletion holds the lane.
	}
	r := v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), ThroughPosition: first[0].GetPosition()}
	if first[0].GetStreamId() == "bad" {
		r.Park = []*v.ParkedEvent{v.ParkedEvent_builder{Position: first[0].GetPosition(), Error: "no address"}.Build()}
	}
	if _, err := b.Ack(b.t.Context(), r.Build()); err != nil {
		b.t.Error(err)
	}
}

// unhurried runs work during a step of the transaction of conn. PostgreSQL ends
// a deletion that is idle for 2 seconds, and on a busy machine the work of a
// test can take longer. The limit is back in force after the step. Tests of the
// limit itself do without this.
func unhurried(t *testing.T, conn *pgx.Conn, work func()) {
	const limit = "idle_in_transaction_session_timeout"
	send := func(sql string) (string, bool) {
		results, err := conn.PgConn().Exec(context.Background(), sql).ReadAll()
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			return "", false
		}
		if len(results[0].Rows) == 0 {
			return "", true
		}
		return string(results[0].Rows[0][0]), true
	}
	before, ok := send("SHOW " + limit)
	if !ok {
		return
	}
	if _, ok = send("SET LOCAL " + limit + " = 0"); !ok {
		return
	}
	work()
	send("SET LOCAL " + limit + " = '" + before + "'")
}

// meanwhile runs other until it ends or waits for the deletion, which does
// nothing itself during a step.
func (b *busyShard) meanwhile(deletion *pgx.Conn, other func()) {
	unhurried(b.t, deletion, func() { b.untilBlocked(deletion, other) })
}

func (b *busyShard) untilBlocked(deletion *pgx.Conn, other func()) {
	done := make(chan struct{})
	b.pending.Go(func() {
		defer close(done)
		other()
	})
	for !b.blocks(deletion) {
		select {
		case <-done:
			return
		default:
		}
	}
}

// awaitWaiter returns once the deletion waits for a lock of conn. It fails the
// test and returns false if the deletion ends without that.
func (b *busyShard) awaitWaiter(conn *pgx.Conn) bool { return b.awaitWaiterOr(conn, b.ended) }

// awaitWaiterOr is awaitWaiter for other work, which closes ended.
func (b *busyShard) awaitWaiterOr(conn *pgx.Conn, ended <-chan struct{}) bool {
	if !b.sawWaiter(conn, ended) {
		b.t.Error("nothing waited for the lock")
		return false
	}
	return true
}

// sawWaiter returns whether it saw a session wait for a lock of conn before the
// deletion ended or over was closed.
func (b *busyShard) sawWaiter(conn *pgx.Conn, over <-chan struct{}) bool {
	for {
		blocks := b.blocks(conn)
		select {
		case <-over:
			return false
		case <-b.ended:
			return false
		default:
		}
		if blocks {
			return true
		}
	}
}

// untilSeen runs a test of what happens while a deletion waits for a table. The
// deletion waits for 300ms only, which a busy machine can miss. The test then
// returns false and gets another database. Everything else that goes wrong
// fails it at once.
func untilSeen(t *testing.T, test func(*testing.T) bool) {
	t.Helper()
	for range 10 {
		if test(t) || t.Failed() {
			return
		}
	}
	t.Fatal("never saw the deletion wait for the lock")
}

// blocks reports whether another session waits for a lock of conn.
func (b *busyShard) blocks(conn *pgx.Conn) (blocks bool) {
	err := b.pool.QueryRow(b.t.Context(), `SELECT EXISTS(SELECT FROM pg_stat_activity
 WHERE datname=current_database() AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid)))`, conn.PgConn().PID()).Scan(&blocks)
	if err != nil {
		b.t.Error(err)
		return true
	}
	return blocks
}

func (b *busyShard) remove(ignored ...string) error {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.t.Context(), 30*time.Second)
	defer cancel()
	return b.removeWithin(ctx, ignored...)
}

// removeWithin may run in a goroutine of the test, so it ends no test itself.
func (b *busyShard) removeWithin(ctx context.Context, ignored ...string) error {
	_, err := b.deleter.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "bad", IgnoredSubscribers: ignored}.Build())
	close(b.ended)
	b.pending.Wait()
	b.ended = make(chan struct{})
	if (b.steps.begin != nil || b.steps.read != nil || b.steps.changed != nil) && b.steps.ran == 0 {
		// Not wrapped, so that no test takes it for the result it expects.
		return fmt.Errorf("no step ran during the deletion, which returned: %v", err)
	}
	return err
}

func (b *busyShard) progress(name string) urdr.Progress {
	b.t.Helper()
	p, err := b.SubscriberProgress(b.t.Context(), []string{name})
	if err != nil {
		b.t.Fatal(err)
	}
	return p[0]
}

// holds checks how many events bad has and whether mail still holds it.
func (b *busyShard) holds(events uint64, parked int) {
	b.t.Helper()
	h, err := b.ReadHistory(b.t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "bad"}.Build())
	if err != nil {
		b.t.Fatal(err)
	}
	list, err := b.ListParked(b.t.Context(), v.ListParkedRequest_builder{Subscriber: "mail", Limit: 10}.Build())
	if err != nil {
		b.t.Fatal(err)
	}
	if got := b.progress("mail").Parked; h.GetThroughVersion() != events || got != parked || len(list.GetStreams()) != parked {
		b.t.Errorf("bad has %d events, mail counts %d parked streams and lists %d. Want %d events and %d parked", h.GetThroughVersion(), got, len(list.GetStreams()), events, parked)
	}
}

// Other work commits after every snapshot that the deletion takes, for as long
// as the deletion lets it.
func TestDeletionFinishesWhileItsShardIsBusy(t *testing.T) {
	t.Parallel()
	for name, other := range map[string]func(*busyShard){
		"a worker acknowledges": (*busyShard).work,
		"an operator pauses and resumes": func(b *busyShard) {
			ps, err := b.SubscriberProgress(b.t.Context(), []string{"mail"})
			if err == nil {
				_, err = b.PauseSubscriber(b.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: !ps[0].Paused}.Build())
			}
			if err != nil {
				b.t.Error(err)
			}
		},
		"a command writes to the stream": func(b *busyShard) {
			if err := b.add("bad", 1); err != nil && connect.CodeOf(err) != connect.CodeFailedPrecondition {
				b.t.Error(err)
			}
		},
		"a command writes to another stream": func(b *busyShard) {
			if err := b.add("good", 1); err != nil {
				b.t.Error(err)
			}
		},
		// PostgreSQL fails an attempt only if both commit during it, in this order.
		"a handler records a step before a command is rejected": func(b *busyShard) {
			if err := errors.Join(b.step(b.t.Context(), "other", "good"), b.reject()); err != nil {
				b.t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			b.steps.read = func(_ int, conn *pgx.Conn) { b.meanwhile(conn, func() { other(b) }) }
			if err := b.remove("mail"); err != nil || b.steps.attempts > 2 {
				t.Fatalf("deletion = %v after %d attempts, want success after at most 2", err, b.steps.attempts)
			}
			b.holds(0, 0)
		})
	}
}

// Each attempt finds a worker that has locked its lane and writes it once the
// deletion waits.
func TestDeletionWaitsForAWorkerWithItsLane(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.steps.begin = func(int, *pgx.Conn) {
		tx, err := b.pool.Begin(t.Context())
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := tx.Exec(t.Context(), `SELECT FROM urdr_grants WHERE name='mail' FOR UPDATE`); err != nil {
			t.Error(err)
		}
		b.pending.Go(func() {
			defer func() { _ = tx.Rollback(context.Background()) }()
			if !b.awaitWaiter(tx.Conn()) {
				return
			}
			if _, err := tx.Exec(t.Context(), `UPDATE urdr_grants SET issued_at=clock_timestamp() WHERE name='mail'`); err != nil {
				t.Error("the worker lost its lane:", err)
			}
			if err := tx.Commit(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	if err := b.remove("mail"); err != nil || b.steps.attempts < 2 || b.steps.n.Load() != 0 {
		t.Fatalf("deletion = %v after %d attempts and %d deadlocks, want success after a wait without any", err, b.steps.attempts, b.steps.n.Load())
	}
	b.holds(0, 0)
}

// The second attempt decides again. It sees an event that a subscriber has not
// read yet, and changes nothing.
func TestDeletionChecksSubscribersAgainAfterAConflict(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	if _, err := b.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index", FromNow: new(true)}.Build()); err != nil {
		t.Fatal(err)
	}
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			unhurried(t, conn, func() {
				if err := b.add("bad", 1); err != nil {
					t.Error(err)
				}
			})
		}
	}
	if err := b.remove("mail"); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), `"index"`) || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d attempts, want the 2nd to name index", err, b.steps.attempts)
	}
	b.holds(2, 1)
}

// A deletion that loses its connection while others wait for it changes
// nothing, and does not keep them waiting.
func TestInterruptedDeletionChangesNothing(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		b.meanwhile(conn, b.work)
		if attempt == 2 {
			if _, err := b.pool.Exec(t.Context(), `SELECT pg_terminate_backend($1)`, conn.PgConn().PID()); err != nil {
				t.Error(err)
			}
		}
	}
	if err := b.remove("mail"); connect.CodeOf(err) != connect.CodeUnavailable || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d attempts, want the 2nd to be interrupted", err, b.steps.attempts)
	}
	b.holds(1, 1)
	b.steps.read = nil
	if err := b.remove("mail"); err != nil {
		t.Fatal(err)
	}
	b.holds(0, 0)
}

// A deletion whose caller gives up while it waits leaves the queue at once. New
// work would otherwise wait behind it for as long as the worker ahead of it.
func TestCancelledDeletionStopsWaiting(t *testing.T) {
	t.Parallel()
	untilSeen(t, cancelsAWaitingDeletion)
}

func cancelsAWaitingDeletion(t *testing.T) bool {
	b := newBusyShard(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b.steps.read = func(_ int, conn *pgx.Conn) { b.meanwhile(conn, b.work) }
	seen, gaveUp := false, make(chan struct{})
	b.steps.begin = func(attempt int, _ *pgx.Conn) {
		if attempt == 3 {
			close(gaveUp)
		}
		if attempt != 2 {
			return
		}
		worker, err := b.pool.Begin(t.Context())
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := worker.Exec(t.Context(), `SELECT FROM urdr_grants WHERE name='mail' FOR UPDATE`); err != nil {
			t.Error(err)
		}
		b.pending.Go(func() {
			defer func() { _ = worker.Rollback(context.Background()) }()
			if seen = b.sawWaiter(worker.Conn(), gaveUp); !seen {
				return
			}
			cancel()
			soon, done := context.WithTimeout(t.Context(), 5*time.Second)
			defer done()
			if _, err := b.StartSubscriber(soon, v.StartSubscriberRequest_builder{Subscriber: "index"}.Build()); err != nil {
				t.Error("a new subscriber waits for the cancelled deletion:", err)
			}
		})
	}
	err := b.removeWithin(ctx, "mail")
	if !seen || b.steps.attempts > 2 {
		return false
	}
	if !errors.Is(err, context.Canceled) || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d attempts, want the 2nd to be cancelled", err, b.steps.attempts)
	}
	b.holds(1, 1)
	return true
}

// Deletions on one shard change the lanes of the same subscribers. They take
// them in one order, so that none waits for another that waits for it.
func TestDeletionsOnOneShardDoNotDeadlock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	broken := &deadlocks{}
	pool := tracedPool(t, broken)
	defer pool.Close()
	c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	const rounds, streams = 5, 4
	var names []string
	for i := range 8 {
		names = append(names, fmt.Sprint("reactor", i))
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: names[i]}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	for round := range rounds {
		var park []*v.ParkedEvent
		id := func(i int) string { return fmt.Sprint(round, "/", i) }
		for i := range streams {
			out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id(i), Command: "add", CommandId: "1", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
			if err != nil {
				t.Fatal(err)
			}
			park = append(park, v.ParkedEvent_builder{Position: tokens.End(t, out.GetToken()), Error: "no address"}.Build())
		}
		for _, name := range names {
			d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: streams}.Build())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Park: park, MaxRetries: new(uint32(0))}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		var deletions sync.WaitGroup
		for i := range streams {
			deletions.Go(func() {
				if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id(i), IgnoredSubscribers: names}.Build()); err != nil {
					t.Error(err)
				}
			})
		}
		deletions.Wait()
	}
	if n := broken.n.Load(); n != 0 {
		t.Errorf("%d deadlocks between %d deletions, want none", n, rounds*streams)
	}
	progress, err := c.SubscriberProgress(ctx, names)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range progress {
		if p.Parked != 0 || p.Behind != 0 {
			t.Errorf("%s has %d parked streams and is %d behind, want none", p.Name, p.Parked, p.Behind)
		}
	}
}
