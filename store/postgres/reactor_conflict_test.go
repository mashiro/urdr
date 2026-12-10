package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// rollbacks counts the transactions rolled back.
type rollbacks struct{ n atomic.Int64 }

func (c *rollbacks) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(d.SQL, "rollback") {
		c.n.Add(1)
	}
	return ctx
}
func (*rollbacks) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// The rounds of a reactor on different shards do not conflict: each claims
// its own position row, and none reads the positions of the others.
func TestReactorRoundsOnDifferentShardsDoNotConflict(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	rb := &rollbacks{}
	cfg.ConnConfig.Tracer = rb
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	perShard := map[int16]int{}
	for i := range 400 {
		ref := store.StreamRef{Type: "cart", ID: fmt.Sprint(i)}
		recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		perShard[recs[0].Shard]++
	}
	rb.n.Store(0)
	var rounds atomic.Int64
	var wg sync.WaitGroup
	for sh := range perShard {
		wg.Go(func() {
			for {
				read, _, _, err := s.ReactShard(ctx, "mailer", sh, 1, func(_ context.Context, recs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
					return len(recs), nil, nil
				})
				if err != nil {
					t.Error(err)
					return
				}
				if read == 0 {
					return
				}
				rounds.Add(1)
			}
		})
	}
	wg.Wait()
	if rounds.Load() != 400 || rb.n.Load() != 0 {
		t.Errorf("%d rounds on %d shards rolled back %d times, want 400 rounds and no rollback", rounds.Load(), len(perShard), rb.n.Load())
	}
}
