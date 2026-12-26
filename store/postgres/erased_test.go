package postgres_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestNoDecisionOnAStreamThatHasGone(t *testing.T) {
	t.Parallel()
	celltest.RunDeletedReads(t, func(t *testing.T) celltest.InterruptedCell {
		pool := postgrestest.Pool(t, 8)
		c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(8))
		if err != nil {
			t.Fatal(err)
		}
		return celltest.InterruptedCell{Cell: c, Fill: func() { fillPages(t, pool) }, Interrupt: func(t *testing.T, commit func(urdr.Cell) error, meanwhile func()) error {
			return interrupted(t, pool, func() error { return commit(c) }, meanwhile)
		}}
	})
}

// fillPages puts many other streams before, between and after those of
// RunDeletedReads, on every shard. A
// serializable transaction remembers the pages of an index that it has read and
// not the rows. In a small table a command and a deletion touch the same page by
// chance, and PostgreSQL refuses the one that commits last although nothing in
// urdr makes them conflict. The tests that use it would pass without the row
// that commands lock against deletions.
func fillPages(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	const others = `unnest(ARRAY['a','m','z']) WITH ORDINALITY AS x(p,o)`
	for _, q := range []string{
		`INSERT INTO urdr_streams(stream_type,stream_id,shard,version,updated_at) SELECT 'order',p||n,0,1,now() FROM generate_series(1,7000) n, others`,
		`INSERT INTO urdr_events(shard,seq,stream_type,stream_id,version,event_case,data,epoch) SELECT s,3*n+o,'order',p||n||'-'||s,1,'placed','','' FROM generate_series(0,7) s, generate_series(1,2000) n, others`,
		`INSERT INTO urdr_shards(shard,seq) SELECT s,6003 FROM generate_series(0,7) s ON CONFLICT(shard) DO UPDATE SET seq=6003`,
		`INSERT INTO urdr_deleted(shard,stream_type,stream_id,deleted_at) SELECT s,'order',p||n,now() FROM generate_series(0,7) s, generate_series(1,2000) n, others`,
		`INSERT INTO urdr_commands(key) SELECT 'c.'||md5(p||n) FROM generate_series(1,7000) n, others`,
		`INSERT INTO urdr_snapshots(shard,stream_type,stream_id,state_version,version,data,recorded_at) SELECT s,'order',p||n,'s',1,'',now() FROM generate_series(0,7) s, generate_series(1,2000) n, others`,
		`INSERT INTO urdr_rows(stream_type,stream_id,list,idx,value,sort,data,version) SELECT 'order',p||n,'orders',i,p||n,'','',1 FROM generate_series(1,7000) n, others, unnest(ARRAY['','email']) i`,
		`ANALYZE`,
	} {
		if _, err := pool.Exec(t.Context(), strings.ReplaceAll(q, "others", others)); err != nil {
			t.Fatal(q, err)
		}
	}
}

// interrupted calls work, stops it at the rows that it checks the contract on and
// runs meanwhile. The snapshot of its transaction is older than that. A lock on a
// table would not do: a connection that has not prepared the statement yet
// already waits for it before the transaction begins.
func interrupted(t *testing.T, pool *pgxpool.Pool, work func() error, meanwhile func()) error {
	t.Helper()
	hold, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(t.Context())) }()
	if _, err := hold.Exec(t.Context(), `SELECT FROM urdr_emission FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- work() }()
	waitForLock(t, pool, 1)
	meanwhile()
	if err := hold.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	return <-done
}

// waitForLock waits until n transactions wait for a lock.
func waitForLock(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		var waits int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&waits); err != nil {
			t.Fatal(err)
		}
		if waits >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("nothing waits for a lock")
		}
	}
}

// A command that reads a stream and the deletion of the stream wait for each
// other's end, whichever comes first.
func TestADeletionAndACommandThatReadsWaitForEachOther(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t, 8)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(8))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	decision := func(id string, version uint64, events ...string) *v.CommitDecisionRequest {
		d := v.CommitDecisionRequest_builder{StreamType: "order", StreamId: id, Command: "place", CommandId: "of-b-" + events[0], ExpectedVersion: version}
		for _, e := range events[1:] {
			d.Events = append(d.Events, v.DecidedEvent_builder{EventCase: e, Data: []byte{1}}.Build())
		}
		return d.Build()
	}
	add := func(id string) {
		t.Helper()
		if _, err := c.CommitDecision(t.Context(), decision(id, 0, id, "placed")); err != nil {
			t.Fatal(err)
		}
	}
	pair := func(id string) error {
		_, err := c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
			decision("b-"+id, 0, id, "placed"), decision(id, 1, id),
		}}.Build())
		return err
	}
	remove := func(id string) error {
		_, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id}.Build())
		return err
	}
	add("warm")
	if err := pair("warm"); err != nil {
		t.Fatal(err)
	}
	// Whoever is first stops with its lock on the rows of deletions, or as the
	// next one to get it.
	race := func(hold string, first, second func() error) (error, error) {
		t.Helper()
		tx, err := pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }()
		if _, err := tx.Exec(t.Context(), hold); err != nil {
			t.Fatal(err)
		}
		one, two := make(chan error, 1), make(chan error, 1)
		go func() { one <- first() }()
		waitForLock(t, pool, 1)
		go func() { two <- second() }()
		waitForLock(t, pool, 2)
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		return <-one, <-two
	}
	add("y-1")
	if decided, removed := race(`SELECT FROM urdr_shards FOR UPDATE`, func() error { return pair("y-1") }, func() error { return remove("y-1") }); decided != nil || removed != nil {
		t.Errorf("the command that came first = %v, and the deletion after it = %v", decided, removed)
	}
	add("y-2")
	// The deletion queues for the table first and the command behind it.
	if removed, decided := race(`SELECT FROM urdr_deletions FOR SHARE`, func() error { return remove("y-2") }, func() error { return pair("y-2") }); removed != nil || !cellatomic.IsDeleted(decided) {
		t.Errorf("the deletion that came first = %v, and the command after it = %v", removed, decided)
	}
	// Without the row nobody would see the other.
	add("y-3")
	if _, err := pool.Exec(t.Context(), `DELETE FROM urdr_deletions`); err != nil {
		t.Fatal(err)
	}
	if err := pair("y-3"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Errorf("a command without the control record = %v", err)
	}
	if err := remove("y-3"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Errorf("a deletion without the control record = %v", err)
	}
	if err := pair("warm"); err != nil {
		t.Errorf("a command that was decided before looks at the control record: %v", err)
	}
}

// A deletion of many events takes long. It holds up the commands that only read
// at its end and not while it removes the events.
func TestALongDeletionLetsCommandsThatReadPass(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t, 8)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	decision := func(id, command string, version uint64, events ...*v.DecidedEvent) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamType: "order", StreamId: id, Command: "place", CommandId: command, ExpectedVersion: version, Events: events}.Build()
	}
	event := v.DecidedEvent_builder{EventCase: "placed", Data: []byte{1}}.Build()
	for _, id := range []string{"long", "other"} {
		if _, err := c.CommitDecision(t.Context(), decision(id, "first", 0, event)); err != nil {
			t.Fatal(err)
		}
	}
	hold, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(t.Context())) }()
	if _, err := hold.Exec(t.Context(), `SELECT FROM urdr_events WHERE stream_id='long' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "long"}.Build())
		done <- err
	}()
	waitForLock(t, pool, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := c.CommitDecision(ctx, decision("other", "quiet", 1)); err != nil {
		t.Errorf("a command without events while the events go: %v", err)
	}
	if _, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("new", "pair", 0, event), decision("other", "pair", 1)}}.Build()); err != nil {
		t.Errorf("a command that reads another stream while the events go: %v", err)
	}
	if err := hold.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A command that holds the lock for longer than the decision to erase may wait
// makes the decision start over and not fail.
func TestTheDecisionToEraseOutlastsASlowCommand(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t, 4)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	e, err := c.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.BeginErasure(t.Context(), v.BeginErasureRequest_builder{SourceEpoch: e.GetSourceEpoch(), OperationId: "one", StreamType: "order", StreamId: "a", Actor: "test"}.Build()); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }()
	if _, err := tx.Exec(t.Context(), `SELECT FROM urdr_deletions WHERE shard=1 FOR SHARE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := c.DecideErasure(t.Context(), v.DecideErasureRequest_builder{SourceEpoch: e.GetSourceEpoch(), OperationId: "one", Actor: "test"}.Build())
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatal("the decision did not wait:", err)
	case <-time.After(500 * time.Millisecond): // Longer than its lock_timeout.
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A command has written the row of a stream and comes to its snapshot when the
// deletion of the stream begins.
func TestADeletionMeetsACommandBeforeItsSnapshot(t *testing.T) {
	t.Parallel()
	seen := &deadlocks{}
	pool := another(t, postgrestest.Pool(t, 8), seen)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	place := func(version uint64) error {
		_, err := c.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{StreamType: "order", StreamId: "a", Command: "place", CommandId: fmt.Sprint(version), ExpectedVersion: version,
			Events:   []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "placed", Data: []byte{1}}.Build()},
			Snapshot: v.StreamSnapshot_builder{StateVersion: "s", Version: version + 1, Data: []byte{1}}.Build()}.Build())
		return err
	}
	if err := place(0); err != nil {
		t.Fatal(err)
	}
	hold, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(t.Context())) }()
	if _, err := hold.Exec(t.Context(), `SELECT FROM urdr_shards FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	placed, removed := make(chan error, 1), make(chan error, 1)
	go func() { placed <- place(1) }()
	waitForLock(t, pool, 1)
	go func() {
		_, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "a"}.Build())
		removed <- err
	}()
	waitForLock(t, pool, 2)
	if err := hold.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if one, two := <-placed, <-removed; one != nil || two != nil {
		t.Errorf("the command = %v, the deletion = %v", one, two)
	}
	if n := seen.n.Load(); n != 0 {
		t.Errorf("%d deadlocks, want none", n)
	}
}

// Commands write to the streams that go, read them and decide without an event
// while two processes delete and erase one after the other. Nobody deadlocks.
func TestDeletionsAndCommandsLockInOneOrder(t *testing.T) {
	t.Parallel()
	const streams = 60
	seen := &deadlocks{}
	pool := another(t, postgrestest.Pool(t, 12), seen)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(4))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	second, err := postgres.NewCell(t.Context(), another(t, pool, seen), postgres.WithShards(4))
	if err != nil {
		t.Fatal(err)
	}
	e, err := c.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	name := func(n int) string { return fmt.Sprint("s", n) }
	event := []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "placed", Data: []byte{1}}.Build()}
	decide := func(id, command string, events []*v.DecidedEvent) (*v.CommitDecisionRequest, error) {
		h, err := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: id}.Build())
		return v.CommitDecisionRequest_builder{StreamType: "order", StreamId: id, Command: "place", CommandId: command, ExpectedVersion: h.GetThroughVersion(), Events: events}.Build(), err
	}
	var removed, committed atomic.Int64
	var work, removals sync.WaitGroup
	ended := make(chan struct{})
	for w := range 8 {
		work.Go(func() {
			r := rand.New(rand.NewPCG(1, uint64(w)))
			for n := 0; ; n++ {
				select {
				case <-ended:
					return
				default:
				}
				// Most of these streams go soon.
				from := int(removed.Load())
				i, j := from+r.IntN(4), from+4+r.IntN(4)
				if r.IntN(2) == 0 {
					i, j = j, i
				}
				one, err := decide(name(i), fmt.Sprint(w, "-", n), event)
				if err != nil {
					t.Error(err)
					return
				}
				if n%3 == 0 {
					one.SetEvents(nil)
					_, err = c.CommitDecision(t.Context(), one)
				} else {
					var two *v.CommitDecisionRequest
					if two, err = decide(name(j), one.GetCommandId(), nil); err != nil {
						t.Error(err)
						return
					}
					// A deletion and a command also meet at the snapshot.
					one.SetSnapshot(v.StreamSnapshot_builder{StateVersion: "s", Version: one.GetExpectedVersion() + 1, Data: []byte{1}}.Build())
					_, err = c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{one, two}}.Build())
				}
				if err == nil {
					committed.Add(1)
				} else if connect.CodeOf(err) != connect.CodeAborted && !cellatomic.IsDeleted(err) && !emission.IsClosed(err) {
					t.Error(err)
					return
				}
			}
		})
	}
	for p, cell := range []urdr.Cell{c, second} {
		removals.Go(func() {
			for n := p; n < streams; n += 2 {
				var err error
				if n%4 < 2 {
					_, err = cell.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: name(n)}.Build())
				} else {
					op := name(n)
					_, err = cell.BeginErasure(t.Context(), v.BeginErasureRequest_builder{SourceEpoch: e.GetSourceEpoch(), OperationId: op, StreamType: "order", StreamId: op, Actor: "test"}.Build())
					if err == nil {
						_, err = cell.DecideErasure(t.Context(), v.DecideErasureRequest_builder{SourceEpoch: e.GetSourceEpoch(), OperationId: op, Actor: "test"}.Build())
					}
					if err == nil {
						_, err = cell.FinishErasure(t.Context(), v.FinishErasureRequest_builder{SourceEpoch: e.GetSourceEpoch(), OperationId: op, Actor: "test"}.Build())
					}
				}
				if err != nil {
					t.Errorf("the removal of %s: %v", name(n), err)
				}
				removed.Add(1)
			}
		})
	}
	removals.Wait()
	close(ended)
	work.Wait()
	if n := seen.n.Load(); n != 0 {
		t.Errorf("%d deadlocks, want none", n)
	}
	if committed.Load() < streams {
		t.Errorf("only %d commands were decided meanwhile", committed.Load())
	}
	t.Logf("%d commands", committed.Load())
}

// Commands that only read can follow each other so closely that one always
// holds the lock. The deletion gets its turn all the same.
func TestCommandsThatReadDoNotStarveADeletion(t *testing.T) {
	t.Parallel()
	const commands = 12
	pool := postgrestest.Pool(t, 16)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{StreamType: "order", StreamId: "a", Command: "place", CommandId: "1",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "placed", Data: []byte{1}}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	var readers sync.WaitGroup
	reading, ended := make(chan struct{}), make(chan struct{})
	var holds atomic.Int64
	for r := range commands {
		readers.Go(func() {
			time.Sleep(time.Duration(r) * 4 * time.Millisecond)
			for {
				select {
				case <-ended:
					return
				default:
				}
				// The lock of a command, for longer than most take.
				if _, err := pool.Exec(t.Context(), `WITH l AS MATERIALIZED (SELECT shard FROM urdr_deletions WHERE shard=1 FOR SHARE) SELECT pg_sleep(0.05) FROM l`); err != nil {
					t.Error(err)
					return
				}
				if holds.Add(1) == commands {
					close(reading)
				}
			}
		})
	}
	<-reading
	before := holds.Load()
	if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "a"}.Build()); err != nil {
		t.Errorf("the deletion beside commands that read: %v", err)
	}
	if n := holds.Load() - before; n > 3*commands {
		t.Errorf("%d commands went before the deletion, want about the %d that were there", n, commands)
	}
	close(ended)
	readers.Wait()
}
