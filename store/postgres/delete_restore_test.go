package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store/postgres"
)

// isolate begins a restore. Its deadlocks count as those of the deletion.
func (b *busyShard) isolate() { b.recovery()() }

// recovery opens the database for a restore, which the returned function begins.
func (b *busyShard) recovery() (isolate func()) {
	r, err := postgres.NewRecovery(b.t.Context(), another(b.t, b.pool, &b.steps.deadlocks), recovery.EpochDirectory(b.t.TempDir()))
	if err != nil {
		b.t.Error("open the recovery:", err)
		return func() {}
	}
	return func() {
		ctx, cancel := context.WithTimeout(b.t.Context(), 30*time.Second)
		defer cancel()
		if err := r.Isolate(ctx, recovery.NewEpoch()); err != nil {
			b.t.Error("isolate:", err)
		}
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

// A restore that commits between two attempts of a deletion refuses the next
// one, with the table locks and, after a wait that was too long, without.
func TestARestoreRefusesARetriedDeletion(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		attempts int
		restore  func(*busyShard)
	}{
		"with the locks": {2, func(b *busyShard) {
			b.steps.read = func(_ int, conn *pgx.Conn) { unhurried(b.t, conn, b.isolate) }
		}},
		"without the locks": {3, func(b *busyShard) {
			maintenance := b.hold(`LOCK TABLE urdr_streams IN SHARE UPDATE EXCLUSIVE MODE`)
			b.steps.read = func(_ int, conn *pgx.Conn) { b.conflict(conn) }
			b.steps.begin = func(attempt int, _ *pgx.Conn) {
				if attempt == 3 {
					if err := maintenance.Rollback(b.t.Context()); err != nil {
						b.t.Error(err)
					}
					b.isolate()
				}
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			tc.restore(b)
			if err := b.remove("mail"); !cellatomic.IsRestored(err) || b.steps.attempts != tc.attempts {
				t.Fatalf("deletion = %v after %d attempts, want attempt %d to be refused", err, b.steps.attempts, tc.attempts)
			}
			var events, parked int
			if err := b.pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM urdr_events WHERE stream_id='bad'),(SELECT parked FROM urdr_grants WHERE name='mail')`).Scan(&events, &parked); err != nil {
				t.Fatal(err)
			}
			if events != 1 || parked != 1 {
				t.Errorf("%d events and %d parked streams remain, want 1 and 1", events, parked)
			}
		})
	}
}

// A restore waits for a deletion that has its locks, also while an append
// waits to write a stream.
func TestARestoreWaitsForALockedDeletion(t *testing.T) {
	t.Parallel()
	untilSeen(t, restoresDuringALockedDeletion)
}

func restoresDuringALockedDeletion(t *testing.T) bool {
	b := newBusyShard(t)
	b.steps.read = func(attempt int, conn *pgx.Conn) {
		if attempt == 1 {
			unhurried(t, conn, b.work)
		}
	}
	seen, gaveUp := false, make(chan struct{})
	b.steps.begin = func(attempt int, deletion *pgx.Conn) {
		if attempt == 3 {
			close(gaveUp)
		}
		if attempt != 2 {
			return
		}
		isolate := b.recovery()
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
			// The restore and the inspection wait for this lock without a limit.
			defer func() { _ = appending.Rollback(context.Background()) }()
			if !b.sawWaiter(appending.Conn(), gaveUp) {
				return
			}
			b.pending.Go(isolate)
			if seen = b.sawWaiter(deletion, gaveUp); !seen {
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
	if !seen {
		return false // The restore may not have begun.
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	r, err := postgres.NewRecovery(ctx, b.pool, recovery.EpochDirectory(b.t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	report, err := r.Inspect(ctx)
	if err != nil || len(report.Problems) != 0 {
		t.Fatal(report, err)
	}
	return true
}
