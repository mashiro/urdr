package history

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestInspectingCopiesDistinguishesAnEmptyStreamFromAFailedRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	cfg := postgrestest.Pool(t, 1).Config()
	cfg.PrepareConn = func(query context.Context, _ *pgx.Conn) (bool, error) {
		if got, ok := query.Deadline(); !ok || !got.Equal(deadline) {
			return true, errors.New("stored copies must use the caller's deadline")
		}
		return true, nil
	}
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r, err := Open(ctx, db, "shop", nil)
	if err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "cart", ID: "one"}
	if rows, err := r.Load(ctx, ref, 0, 1); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}

	// Keep the only connection busy. An optional read can fall back to the
	// log, but checking the stored copies must report the caller's error.
	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	guard, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if copies := r.Read(guard, ref, 0, 1); copies != nil || guard.Err() != nil {
		t.Fatal(copies, guard.Err())
	}
	stop()
	if _, err := r.Load(guard, ref, 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("reading stored copies returned %v, want cancellation", err)
	}
}
