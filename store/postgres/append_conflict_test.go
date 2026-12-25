package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Appends to different streams do not conflict, however few streams there
// are: an append checks its stream's version by writing the stream's row, and
// reads no row of urdr_streams. PostgreSQL scans a small table from end to
// end, and under SERIALIZABLE such a read locks all of it.
func TestAppendsToDifferentStreamsDoNotConflict(t *testing.T) {
	t.Parallel()
	one := func(ref store.StreamRef, v uint64) []postgres.StreamAppend {
		return []postgres.StreamAppend{{Stream: ref, Expected: v, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}
	}
	paths := map[string]func(ctx context.Context, s *postgres.TestDatabase, ref, other store.StreamRef, v uint64) error{
		"alone": func(ctx context.Context, s *postgres.TestDatabase, ref, _ store.StreamRef, v uint64) error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: one(ref, v)})
			return err
		},
		"with a key": func(ctx context.Context, s *postgres.TestDatabase, ref, _ store.StreamRef, v uint64) error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: one(ref, v), Outcome: &postgres.Outcome{
				Key: fmt.Sprintf("%s/%d", ref.ID, v), Command: "add", Streams: []postgres.StreamVersion{{Stream: ref, Version: v + 1}},
			}})
			return err
		},
		"on two streams": func(ctx context.Context, s *postgres.TestDatabase, ref, other store.StreamRef, v uint64) error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: append(one(ref, v), one(other, v)...)})
			return err
		},
	}
	for name, appendTo := range paths {
		for _, analyzed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/analyzed=%t", name, analyzed), func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				rb := &rollbacks{}
				pool := tracedPool(t, rb)
				defer pool.Close()
				s := postgres.NewTestDatabase(pool)
				if err := s.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				// Eight pairs of streams, each stream on a shard of its own: appends on
				// one shard wait for its sequence, which is another matter.
				var refs []store.StreamRef
				taken := map[int]bool{}
				for i := 0; len(refs) < 16; i++ {
					ref := store.StreamRef{Type: "cart", ID: fmt.Sprint(i)}
					if sh := store.Shard(ref, 64); !taken[sh] {
						taken[sh] = true
						refs = append(refs, ref)
						if _, err := s.AppendBatch(ctx, postgres.Append{Writes: one(ref, 0)}); err != nil {
							t.Fatal(err)
						}
					}
				}
				if analyzed {
					if _, err := pool.Exec(ctx, `ANALYZE`); err != nil {
						t.Fatal(err)
					}
				}
				rb.n.Store(0)
				var wg sync.WaitGroup
				for i := range 8 {
					wg.Go(func() {
						for v := uint64(1); v <= 50; v++ {
							if err := appendTo(ctx, s, refs[2*i], refs[2*i+1], v); err != nil {
								t.Error(err)
								return
							}
						}
					})
				}
				wg.Wait()
				if n := rb.n.Load(); n != 0 {
					t.Errorf("400 appends to eight streams rolled back %d times, want none", n)
				}
			})
		}
	}
}

// An append that expects events of a stream without any is refused as one at
// another version is, and leaves no row of the stream behind, on each path.
func TestAnAppendExpectingEventsOfANewStreamWritesNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	ref, other := store.StreamRef{Type: "cart", ID: "1"}, store.StreamRef{Type: "cart", ID: "2"}
	events := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	for name, try := range map[string]func() error{
		"alone": func() error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: ref, Expected: 3, Events: events}}})
			return err
		},
		"several events": func() error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: ref, Expected: 3, Events: append(events, events...)}}})
			return err
		},
		"with a key": func() error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: ref, Expected: 3, Events: events}}, Outcome: &postgres.Outcome{Key: "k", Command: "add"}})
			return err
		},
		"on two streams": func() error {
			_, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: other, Events: events}, {Stream: ref, Expected: 3, Events: events}}})
			return err
		},
	} {
		if err := try(); !errors.Is(err, postgres.ErrVersionConflict) {
			t.Errorf("%s: %v, want a version conflict", name, err)
		}
		var rows, commands int
		if err := pool.QueryRow(ctx, `SELECT (SELECT COUNT(*) FROM urdr_streams), (SELECT COUNT(*) FROM urdr_commands)`).Scan(&rows, &commands); err != nil {
			t.Fatal(err)
		}
		if rows != 0 || commands != 0 {
			t.Errorf("%s: left %d stream rows and %d outcomes, want none", name, rows, commands)
		}
	}
	// The stream is still new.
	if _, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: ref, Events: events}}}); err != nil {
		t.Fatal(err)
	}
	// And one at version 1 refuses version 0 and version 3 alike.
	for _, v := range []uint64{0, 3} {
		if _, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{{Stream: ref, Expected: v, Events: events}}}); !errors.Is(err, postgres.ErrVersionConflict) {
			t.Errorf("expecting %d of a stream at 1: %v, want a version conflict", v, err)
		}
	}
}

// rollbacks counts the transactions rolled back.
type rollbacks struct{ n atomic.Int64 }

func (c *rollbacks) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(d.SQL, "rollback") {
		c.n.Add(1)
	}
	return ctx
}

func (*rollbacks) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
