package postgres_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
)

type checkpointCalls struct {
	appendCalls
	grouped atomic.Bool
}

func (c *checkpointCalls) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	// Two transaction settings precede the checkpoint statements.
	if data.Batch.Len() > 3 {
		c.grouped.Store(true)
	}
	return ctx
}

// Concurrent checkpoints share database calls. Losing the comparison on
// one shard must not lose another shard's progress or repeat its handler.
func TestConcurrentCheckpoints(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	calls := &checkpointCalls{}
	pool := tracedPool(t, calls)
	t.Cleanup(pool.Close)
	s := postgres.New(pool, postgres.WithCheckpointWriters(2))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	const shards = 32
	if _, err := pool.Exec(ctx, "INSERT INTO urdr_followers(name,shard,seq) VALUES ('index', 7, 2)"); err != nil {
		t.Fatal(err)
	}
	var ready, done sync.WaitGroup
	var handled atomic.Int32
	ready.Add(shards)
	calls.grouped.Store(false)
	for shard := range int16(shards) {
		done.Go(func() {
			records := []store.Record{{Shard: shard, Seq: 1}}
			n, paused, err := s.ReactRecords(ctx, "index", shard, 0, records, func(context.Context, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error) {
				if handled.Add(1) <= shards {
					ready.Done()
				}
				ready.Wait()
				return 1, nil, nil
			})
			want := 1
			if shard == 7 {
				want = 0
			}
			if n != want || paused || err != nil {
				t.Errorf("shard %d = %d, %v, %v, want %d", shard, n, paused, err, want)
			}
		})
	}
	done.Wait()
	if !calls.grouped.Load() {
		t.Error("no checkpoints shared a database call")
	}
	if got := handled.Load(); got != shards {
		t.Errorf("handled %d times", got)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM urdr_followers WHERE name='index' AND seq=CASE WHEN shard=7 THEN 2 ELSE 1 END").Scan(&count); err != nil || count != shards {
		t.Fatalf("checkpoints = %d, %v", count, err)
	}
}

func TestCheckpointWritersRejectsNegativeLimit(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("negative writer limit accepted")
		}
	}()
	postgres.WithCheckpointWriters(-1)
}
