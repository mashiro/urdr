package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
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
	one := func(ref store.StreamRef, v uint64) []store.Write {
		return []store.Write{{Stream: ref, Expected: v, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}
	}
	paths := map[string]func(ctx context.Context, s *postgres.Store, ref, other store.StreamRef, v uint64) error{
		"alone": func(ctx context.Context, s *postgres.Store, ref, _ store.StreamRef, v uint64) error {
			_, err := s.Append(ctx, store.Append{Writes: one(ref, v)}, nil)
			return err
		},
		"with a key": func(ctx context.Context, s *postgres.Store, ref, _ store.StreamRef, v uint64) error {
			_, err := s.Append(ctx, store.Append{Writes: one(ref, v), Outcome: &store.Outcome{
				Key: fmt.Sprintf("%s/%d", ref.ID, v), Command: "add", Streams: []store.StreamVersion{{Stream: ref, Version: v + 1}},
			}}, nil)
			return err
		},
		"with an inline callback": func(ctx context.Context, s *postgres.Store, ref, _ store.StreamRef, v uint64) error {
			_, err := s.Append(ctx, store.Append{Writes: one(ref, v)}, func(context.Context, store.Tx, []store.Record) error { return nil })
			return err
		},
		"on two streams": func(ctx context.Context, s *postgres.Store, ref, other store.StreamRef, v uint64) error {
			_, err := s.Append(ctx, store.Append{Writes: append(one(ref, v), one(other, v)...)}, nil)
			return err
		},
	}
	for name, appendTo := range paths {
		for _, analyzed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/analyzed=%t", name, analyzed), func(t *testing.T) {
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
				// Eight pairs of streams, each stream on a shard of its own: appends on
				// one shard wait for its sequence, which is another matter.
				var refs []store.StreamRef
				taken := map[int16]bool{}
				for i := 0; len(refs) < 16; i++ {
					ref := store.StreamRef{Type: "cart", ID: fmt.Sprint(i)}
					if sh := store.Shard(ref, 64); !taken[sh] {
						taken[sh] = true
						refs = append(refs, ref)
						if _, err := s.Append(ctx, store.Append{Writes: one(ref, 0)}, nil); err != nil {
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
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ref, other := store.StreamRef{Type: "cart", ID: "1"}, store.StreamRef{Type: "cart", ID: "2"}
	events := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	inline := func(context.Context, store.Tx, []store.Record) error { return nil }
	for name, try := range map[string]func() error{
		"alone": func() error {
			_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 3, Events: events}}}, nil)
			return err
		},
		"several events": func() error {
			_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 3, Events: append(events, events...)}}}, nil)
			return err
		},
		"with a key": func() error {
			_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 3, Events: events}}, Outcome: &store.Outcome{Key: "k", Command: "add"}}, nil)
			return err
		},
		"with an inline callback": func() error {
			_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 3, Events: events}}}, inline)
			return err
		},
		"on two streams": func() error {
			_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: other, Events: events}, {Stream: ref, Expected: 3, Events: events}}}, nil)
			return err
		},
	} {
		if err := try(); !errors.Is(err, store.ErrVersionConflict) {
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
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: events}}}, nil); err != nil {
		t.Fatal(err)
	}
	// And one at version 1 refuses version 0 and version 3 alike.
	for _, v := range []uint64{0, 3} {
		if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: v, Events: events}}}, nil); !errors.Is(err, store.ErrVersionConflict) {
			t.Errorf("expecting %d of a stream at 1: %v, want a version conflict", v, err)
		}
	}
}

// What an application writes in the transaction does not conflict either when
// it changes different rows of a small table by key: the store's transactions
// keep PostgreSQL from scanning a table from end to end where an index
// serves, since under SERIALIZABLE such a scan locks all of the table. The
// setting ends with the transaction.
func TestChangesOfDifferentRowsOfASmallTableDoNotConflict(t *testing.T) {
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
	// Room on the table's page for every version of its rows: an update that
	// finds none adds an index entry, and the page of an index is what a scan
	// of it locks, whichever row it looks for.
	if _, err := pool.Exec(ctx, `CREATE TABLE carts (cart_id TEXT PRIMARY KEY, items INT NOT NULL) WITH (fillfactor = 10)`); err != nil {
		t.Fatal(err)
	}
	var refs []store.StreamRef
	taken := map[int16]bool{}
	for i := 0; len(refs) < 8; i++ {
		ref := store.StreamRef{Type: "cart", ID: fmt.Sprint(i)}
		if sh := store.Shard(ref, 64); !taken[sh] {
			taken[sh] = true
			refs = append(refs, ref)
			if _, err := pool.Exec(ctx, `INSERT INTO carts VALUES ($1, 0)`, ref.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := pool.Exec(ctx, `ANALYZE`); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, ref := range refs {
		wg.Go(func() {
			for v := range uint64(20) {
				_, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: v, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}},
					func(ctx context.Context, tx store.Tx, _ []store.Record) error {
						return tx.Exec(ctx, `UPDATE carts SET items = items + 1 WHERE cart_id = $1`, ref.ID)
					})
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if n := rb.n.Load(); n != 0 {
		t.Errorf("160 appends that each update their own row rolled back %d times, want none", n)
	}
	var setting string
	if err := pool.QueryRow(ctx, `SHOW enable_seqscan`).Scan(&setting); err != nil || setting != "on" {
		t.Errorf("enable_seqscan outside a transaction of the store = %q, %v, want on", setting, err)
	}
}

// The setting reaches an application's statements on every path that runs
// them: a transaction begun in a batch, and one begun alone.
func TestCallbacksOfTheStoreRunWithoutSequentialScans(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	setting := func(path string) func(context.Context, store.Tx) error {
		return func(ctx context.Context, tx store.Tx) error {
			var v string
			if err := postgres.Tx(tx).QueryRow(ctx, `SHOW enable_seqscan`).Scan(&v); err != nil {
				return err
			}
			if v != "off" {
				t.Errorf("enable_seqscan in the callback of %s = %q, want off", path, v)
			}
			return nil
		}
	}
	if err := s.Migrate(ctx, setting("Migrate")); err != nil {
		t.Fatal(err)
	}
	events := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	a, b := store.StreamRef{Type: "cart", ID: "a"}, store.StreamRef{Type: "cart", ID: "b"}
	for _, c := range []struct {
		path   string
		writes []store.Write
	}{
		{"an append to one stream", []store.Write{{Stream: a, Events: events}}},
		{"an append to two streams", []store.Write{{Stream: a, Expected: 1, Events: events}, {Stream: b, Events: events}}},
	} {
		check := setting(c.path)
		_, err := s.Append(ctx, store.Append{Writes: c.writes}, func(ctx context.Context, tx store.Tx, _ []store.Record) error {
			return check(ctx, tx)
		})
		if err != nil {
			t.Fatalf("%s: %v", c.path, err)
		}
	}
}
