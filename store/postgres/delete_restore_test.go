package postgres_test

import (
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store/postgres"
)

// isolate begins a restore. Its deadlocks count as those of the deletion.
func (b *busyShard) isolate() {
	r, err := postgres.NewRecovery(b.t.Context(), another(b.t, b.pool, &b.steps.deadlocks))
	if err == nil {
		err = r.Isolate(b.t.Context(), recovery.NewEpoch())
	}
	if err != nil {
		b.t.Error("isolate:", err)
	}
}

// A restore takes the tables in the order of every other transaction. Each one
// here has its first when the restore asks for all of them.
func TestARestoreLocksInOneOrder(t *testing.T) {
	t.Parallel()
	for name, w := range tableWriters() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			if w.prepare != nil {
				if err := w.prepare(b); err != nil {
					t.Fatal(err)
				}
			}
			var restore sync.WaitGroup
			w.run(b, func(conn *pgx.Conn) {
				ended := make(chan struct{})
				restore.Go(func() {
					defer close(ended)
					b.isolate()
				})
				b.awaitWaiterOr(conn, ended)
			})
			restore.Wait()
			if n := b.steps.n.Load(); n != 0 {
				t.Errorf("%d deadlocks, want none", n)
			}
		})
	}
}

// An append writes its stream and then the counter of its shard, in one batch.
func TestARestoreWaitsForAnAppend(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	appending := b.hold(`UPDATE urdr_streams SET version=version WHERE stream_id='good'`)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		b.isolate()
	}()
	b.awaitWaiterOr(appending.Conn(), ended)
	if _, err := appending.Exec(t.Context(), `UPDATE urdr_shards SET seq=seq WHERE shard=0`); err != nil {
		t.Error("append:", err)
	}
	if err := appending.Commit(t.Context()); err != nil {
		t.Error("append:", err)
	}
	<-ended
	if n := b.steps.n.Load(); n != 0 {
		t.Errorf("%d deadlocks, want none", n)
	}
}

// A restore that commits between two attempts of a deletion refuses the second.
func TestARestoreRefusesARetriedDeletion(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.steps.read = func(attempt int, _ *pgx.Conn) {
		if attempt == 1 {
			b.isolate()
		}
	}
	if err := b.remove("mail"); !cellatomic.IsRestored(err) || b.steps.attempts != 2 {
		t.Fatalf("deletion = %v after %d attempts, want the 2nd to be refused", err, b.steps.attempts)
	}
	var events, parked int
	if err := b.pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM urdr_events WHERE stream_id='bad'),(SELECT parked FROM urdr_grants WHERE name='mail')`).Scan(&events, &parked); err != nil {
		t.Fatal(err)
	}
	if events != 1 || parked != 1 {
		t.Errorf("%d events and %d parked streams remain, want 1 and 1", events, parked)
	}
}

// A restore waits for a deletion that has its locks, also while an append
// waits to write a stream.
func TestARestoreWaitsForALockedDeletion(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			b.work()
		}
	}
	b.steps.begin = func(attempt int, deletion *pgx.Conn) {
		if attempt != 2 {
			return
		}
		// An append writes its stream and then the counter of its shard.
		appending, err := b.pool.Begin(t.Context())
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := appending.Exec(t.Context(), `UPDATE urdr_streams SET version=version WHERE stream_id='good'`); err != nil {
			t.Error(err)
		}
		b.pending.Go(func() {
			if !b.awaitWaiter(appending.Conn()) {
				return
			}
			b.pending.Go(b.isolate)
			if !b.awaitWaiter(deletion) {
				return
			}
			if _, err := appending.Exec(t.Context(), `UPDATE urdr_shards SET seq=seq WHERE shard=0`); err != nil {
				t.Error("append:", err)
			}
			if err := appending.Commit(t.Context()); err != nil {
				t.Error("append:", err)
			}
		})
	}
	if err := b.remove("mail"); err != nil && !cellatomic.IsRestored(err) || b.steps.n.Load() != 0 {
		t.Fatalf("deletion = %v after %d attempts and %d deadlocks, want none and success or a refusal", err, b.steps.attempts, b.steps.n.Load())
	}
	r, err := postgres.NewRecovery(t.Context(), b.pool)
	if err != nil {
		t.Fatal(err)
	}
	report, err := r.Inspect(t.Context())
	if err != nil || len(report.Problems) != 0 {
		t.Fatal(report, err)
	}
}
