package postgres_test

import (
	"context"
	"errors"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
)

// notes makes the table the callbacks of these tests write.
func notes(t *testing.T, s *postgres.Store) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `CREATE TABLE notes (id TEXT PRIMARY KEY, n INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
}

func countNotes(t *testing.T, s *postgres.Store) (n int) {
	t.Helper()
	if err := s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM notes`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func unkeyed(id string, expected uint64) store.Append {
	a := keyedAppend(id, expected, "", "added")
	a.Outcome = nil
	return a
}

// What an inline callback executes travels with COMMIT: a command with a
// callback is two round trips, however many statements the callback runs.
func TestStatementsOfAnInlineCallbackTravelWithCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	notes(t, s)
	write := func(ctx context.Context, tx store.Tx, recs []store.Record) error {
		if err := tx.Exec(ctx, `INSERT INTO notes VALUES ($1, 1)`, recs[0].Stream.ID); err != nil {
			return err
		}
		return tx.Exec(ctx, `UPDATE notes SET n = n + 1 WHERE id = $1`, recs[0].Stream.ID)
	}
	for name, a := range map[string]store.Append{
		"without a command id": unkeyed("1", 0),
		"with a command id":    keyedAppend("2", 0, "k2", "added"),
	} {
		// Once before counting: a statement not yet prepared on the
		// connection costs a round trip of its own.
		warm := a
		warm.Writes = []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "warm " + name}, Events: a.Writes[0].Events}}
		if warm.Outcome != nil {
			o := *warm.Outcome
			o.Key, o.Streams = "warm", []store.StreamVersion{{Stream: warm.Writes[0].Stream, Version: 1}}
			warm.Outcome = &o
		}
		if _, err := s.Append(ctx, warm, write); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		calls.calls.Store(0)
		if _, err := s.Append(ctx, a, write); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("%s: an append whose callback runs two statements used %d database calls, want 2", name, n)
		}
		var n int
		if err := s.Pool().QueryRow(ctx, `SELECT n FROM notes WHERE id = $1`, a.Writes[0].Stream.ID).Scan(&n); err != nil || n != 2 {
			t.Errorf("%s: the callback's row holds %d, %v; want 2", name, n, err)
		}
	}
	if o, ok, err := s.Outcome(ctx, "k2", 0); err != nil || !ok || o.Token == "" {
		t.Errorf("the outcome of the command with an id = %+v, %v, %v; want it recorded with its token", o, ok, err)
	}
}

// A statement that fails after the callback returned fails the append, and
// nothing of it is kept.
func TestAFailedStatementOfAnInlineCallbackFailsTheAppend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	notes(t, s)
	if _, err := s.Pool().Exec(ctx, `INSERT INTO notes VALUES ('taken', 0)`); err != nil {
		t.Fatal(err)
	}
	_, err := s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		if err := tx.Exec(ctx, `INSERT INTO notes VALUES ('kept?', 1)`); err != nil {
			return err
		}
		return tx.Exec(ctx, `INSERT INTO no_such_table VALUES (1)`)
	})
	if err == nil {
		t.Fatal("an append whose callback wrote to a missing table succeeded")
	}
	_, err = s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		return tx.Exec(ctx, `INSERT INTO notes VALUES ('taken', 1)`)
	})
	if !s.IsUniqueViolation(err) {
		t.Fatalf("an append whose callback took a taken key = %v, want a unique violation", err)
	}
	if n := countNotes(t, s); n != 1 {
		t.Errorf("%d notes, want only the one from before", n)
	}
	if recs, err := s.Append(ctx, unkeyed("1", 0), nil); err != nil || len(recs) != 1 {
		t.Errorf("the stream of the failed appends took %v, %v; want it still empty and the append to succeed", recs, err)
	}
}

// A callback that fails sends none of its statements.
func TestAFailedInlineCallbackSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	notes(t, s)
	failed := errors.New("no")
	calls.calls.Store(0)
	_, err := s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		if err := tx.Exec(ctx, `INSERT INTO notes VALUES ('a', 1)`); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("append = %v, want the callback's error", err)
	}
	// The batch that begins and the ROLLBACK.
	if n := calls.calls.Load(); n != 2 {
		t.Errorf("a failed callback used %d database calls, want 2", n)
	}
	if n := countNotes(t, s); n != 0 {
		t.Errorf("%d notes of a failed callback, want none", n)
	}
}

// A read in a callback sees what the callback executed before it, through
// the store's transaction and through pgx's.
func TestAReadInAnInlineCallbackSeesItsStatements(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	notes(t, s)
	for _, a := range []store.Append{
		unkeyed("1", 0),
		{Writes: []store.Write{unkeyed("2", 0).Writes[0], unkeyed("3", 0).Writes[0]}},
	} {
		id := a.Writes[0].Stream.ID
		_, err := s.Append(ctx, a, func(ctx context.Context, tx store.Tx, _ []store.Record) error {
			if err := tx.Exec(ctx, `INSERT INTO notes VALUES ($1, 1)`, id); err != nil {
				return err
			}
			var n int
			if err := tx.QueryRow(ctx, `SELECT n FROM notes WHERE id = $1`, id).Scan(&n); err != nil || n != 1 {
				t.Errorf("QueryRow after Exec = %d, %v; want 1", n, err)
			}
			if err := tx.Exec(ctx, `UPDATE notes SET n = 2 WHERE id = $1`, id); err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `SELECT n FROM notes WHERE id = $1`, id)
			if err != nil {
				return err
			}
			for rows.Next() {
				if err := rows.Scan(&n); err != nil {
					return err
				}
			}
			rows.Close()
			if n != 2 {
				t.Errorf("Query after Exec = %d, want 2", n)
			}
			if err := tx.Exec(ctx, `UPDATE notes SET n = 3 WHERE id = $1`, id); err != nil {
				return err
			}
			if err := postgres.Tx(tx).QueryRow(ctx, `SELECT n FROM notes WHERE id = $1`, id).Scan(&n); err != nil || n != 3 {
				t.Errorf("pgx's QueryRow after Exec = %d, %v; want 3", n, err)
			}
			return tx.Exec(ctx, `UPDATE notes SET n = 4 WHERE id = $1`, id)
		})
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := s.Pool().QueryRow(ctx, `SELECT n FROM notes WHERE id = $1`, id).Scan(&n); err != nil || n != 4 {
			t.Errorf("the row after the append = %d, %v; want 4", n, err)
		}
	}
}

// A command on two streams is two round trips: BEGIN with the claims of its
// streams and sequences, then its events with COMMIT. With an inline
// callback the callback's statements and COMMIT are a third.
func TestAnAppendToTwoStreamsIsTwoRoundTrips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	notes(t, s)
	event := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	a, b := store.StreamRef{Type: "cart", ID: "a"}, store.StreamRef{Type: "cart", ID: "b"}
	two := func(version uint64, key string) store.Append {
		ap := store.Append{Writes: []store.Write{{Stream: a, Expected: version, Events: event}, {Stream: b, Expected: version, Events: event}}}
		if key != "" {
			ap.Outcome = &store.Outcome{Key: key, Command: "x.v1.Do",
				Streams: []store.StreamVersion{{Stream: a, Version: version + 1}, {Stream: b, Version: version + 1}}}
		}
		return ap
	}
	write := func(ctx context.Context, tx store.Tx, recs []store.Record) error {
		return tx.Exec(ctx, `INSERT INTO notes VALUES ($1, 1)`, recs[0].Key().String())
	}
	// Once each before counting: a statement not yet prepared on the
	// connection costs a round trip of its own.
	if _, err := s.Append(ctx, two(0, "k0"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, two(1, "k1"), write); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Tx, []store.Record) error
		want   int64
	}{
		{"without a command id", two(2, ""), nil, 2},
		{"with a command id", two(3, "k3"), nil, 2},
		{"with a callback", two(4, ""), write, 3},
		{"with a command id and a callback", two(5, "k5"), write, 3},
	} {
		calls.calls.Store(0)
		recs, err := s.Append(ctx, c.a, c.inline)
		if err != nil || len(recs) != 2 {
			t.Fatalf("%s: %v, %v", c.name, recs, err)
		}
		if n := calls.calls.Load(); n != c.want {
			t.Errorf("%s: an append to two streams used %d database calls, want %d", c.name, n, c.want)
		}
	}
	for _, key := range []string{"k3", "k5"} {
		if o, ok, err := s.Outcome(ctx, key, 0); err != nil || !ok || o.Token == "" {
			t.Errorf("the outcome of %s = %+v, %v, %v; want it recorded with its token", key, o, ok, err)
		}
	}
	if _, err := s.Append(ctx, two(6, "k5"), nil); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Errorf("an append with a used command id = %v, want ErrDuplicateCommand", err)
	}
	if _, err := s.Append(ctx, two(3, ""), nil); !errors.Is(err, store.ErrVersionConflict) {
		t.Errorf("an append at an old version = %v, want ErrVersionConflict", err)
	}
	if n := countNotes(t, s); n != 3 {
		t.Errorf("%d notes, want the three of the callbacks that committed", n)
	}
}
