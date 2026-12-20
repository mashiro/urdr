package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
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
func TestStatementsOfAnInlineCallbackTravelWithTheAppend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	notes(t, s)
	write := func(ctx context.Context, tx store.Writer, recs []store.Record) error {
		if err := postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ($1, 1)`, recs[0].Stream.ID); err != nil {
			return err
		}
		return postgres.ExecForTest(ctx, tx, `UPDATE notes SET n = n + 1 WHERE id = $1`, recs[0].Stream.ID)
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
		if n := calls.calls.Load(); n != 1 {
			t.Errorf("%s: an append whose callback runs two statements used %d database calls, want 1", name, n)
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
	_, err := s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Writer, _ []store.Record) error {
		if err := postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ('kept?', 1)`); err != nil {
			return err
		}
		return postgres.ExecForTest(ctx, tx, `INSERT INTO no_such_table VALUES (1)`)
	})
	if err == nil {
		t.Fatal("an append whose callback wrote to a missing table succeeded")
	}
	_, err = s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Writer, _ []store.Record) error {
		return postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ('taken', 1)`)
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
	_, err := s.Append(ctx, unkeyed("1", 0), func(ctx context.Context, tx store.Writer, _ []store.Record) error {
		if err := postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ('a', 1)`); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("append = %v, want the callback's error", err)
	}
	// The callback failed before the append was sent, and again in its
	// transaction: the batch that begins and the ROLLBACK.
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
		_, err := s.Append(ctx, a, func(ctx context.Context, tx store.Writer, _ []store.Record) error {
			if err := postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ($1, 1)`, id); err != nil {
				return err
			}
			var n int
			if err := postgres.QueryRowForTest(ctx, tx, `SELECT n FROM notes WHERE id = $1`, id).Scan(&n); err != nil || n != 1 {
				t.Errorf("QueryRow after Exec = %d, %v; want 1", n, err)
			}
			if err := postgres.ExecForTest(ctx, tx, `UPDATE notes SET n = 2 WHERE id = $1`, id); err != nil {
				return err
			}
			rows, err := postgres.QueryForTest(ctx, tx, `SELECT n FROM notes WHERE id = $1`, id)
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
			if err := postgres.ExecForTest(ctx, tx, `UPDATE notes SET n = 3 WHERE id = $1`, id); err != nil {
				return err
			}
			if err := postgres.Tx(tx).QueryRow(ctx, `SELECT n FROM notes WHERE id = $1`, id).Scan(&n); err != nil || n != 3 {
				t.Errorf("pgx's QueryRow after Exec = %d, %v; want 3", n, err)
			}
			return postgres.ExecForTest(ctx, tx, `UPDATE notes SET n = 4 WHERE id = $1`, id)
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

// A command on two streams is one round trip, like one on one stream: the
// claims of its streams and its events. With an inline callback that asks
// for the records' sequences
// the callback's statements and COMMIT are a second.
func TestAnAppendToTwoStreamsIsOneRoundTrip(t *testing.T) {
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
	write := func(ctx context.Context, tx store.Writer, recs []store.Record) error {
		if recs[0].Seq == 0 {
			return store.ErrUnconfirmed
		}
		return postgres.ExecForTest(ctx, tx, `INSERT INTO notes VALUES ($1, 1)`, recs[0].Key().String())
	}
	// Once each before counting: a statement not yet prepared on the
	// connection costs a round trip of its own.
	if _, err := s.Append(ctx, two(0, "k0"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, two(1, "k1"), write); err != nil {
		t.Fatal(err)
	}
	tokens := map[string]string{}
	for _, c := range []struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Writer, []store.Record) error
		want   int64
	}{
		{"without a command id", two(2, ""), nil, 1},
		{"with a command id", two(3, "k3"), nil, 1},
		{"with a callback", two(4, ""), write, 2},
		{"with a command id and a callback", two(5, "k5"), write, 2},
	} {
		calls.calls.Store(0)
		recs, err := s.Append(ctx, c.a, c.inline)
		if err != nil || len(recs) != 2 || recs[0].Stream != a || recs[1].Stream != b {
			t.Fatalf("%s: %v, %v", c.name, recs, err)
		}
		if c.a.Outcome != nil {
			tokens[c.a.Outcome.Key] = store.FormatToken(recs[0].Key(), recs[1].Key())
		}
		if n := calls.calls.Load(); n != c.want {
			t.Errorf("%s: an append to two streams used %d database calls, want %d", c.name, n, c.want)
		}
	}
	for _, key := range []string{"k3", "k5"} {
		if o, ok, err := s.Outcome(ctx, key, 0); err != nil || !ok || o.Token == "" || o.Token != tokens[key] {
			t.Errorf("the outcome of %s = %+v, %v, %v; want it recorded with the token %s", key, o, ok, err, tokens[key])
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

// The outcome of a command on two streams names the last sequence of each
// shard it wrote to, whether the streams share a shard or not, as the token
// of its records does.
func TestTheOutcomeOfAnAppendToTwoStreamsNamesItsLastSequences(t *testing.T) {
	t.Parallel()
	for _, shards := range []int{1, 64} {
		ctx := t.Context()
		s := postgrestest.Open(t, postgres.WithShards(shards))
		if err := s.Migrate(ctx, nil); err != nil {
			t.Fatal(err)
		}
		a, b := store.StreamRef{Type: "cart", ID: "b"}, store.StreamRef{Type: "cart", ID: "a"}
		if shards > 1 && store.Shard(a, shards) == store.Shard(b, shards) {
			t.Fatalf("the streams share a shard of %d, want two", shards)
		}
		events := func(n int) (out []store.NewEvent) {
			for range n {
				out = append(out, store.NewEvent{Case: "added", Data: []byte("x")})
			}
			return out
		}
		for i, c := range []struct{ na, nb int }{{2, 3}, {1, 0}, {0, 2}, {0, 0}} {
			va, vb := uint64(0), uint64(0)
			if i > 0 {
				va, vb = 2, 3
			}
			if i > 1 {
				va = 3
			}
			if i > 2 {
				vb = 5
			}
			key := fmt.Sprintf("k%d", i)
			recs, err := s.Append(ctx, store.Append{
				Writes: []store.Write{{Stream: a, Expected: va, Events: events(c.na)}, {Stream: b, Expected: vb, Events: events(c.nb)}},
				Outcome: &store.Outcome{Key: key, Command: "x.v1.Do", Streams: []store.StreamVersion{
					{Stream: a, Version: va + uint64(c.na)}, {Stream: b, Version: vb + uint64(c.nb)}}},
			}, nil)
			if err != nil || len(recs) != c.na+c.nb {
				t.Fatalf("%d shards, append %d: %v, %v", shards, i, recs, err)
			}
			keys := make([]store.EventKey, len(recs))
			for j, r := range recs {
				keys[j] = r.Key()
				want := a
				if j >= c.na {
					want = b
				}
				if r.Stream != want {
					t.Errorf("%d shards, append %d: record %d is of %v, want %v", shards, i, j, r.Stream, want)
				}
			}
			o, ok, err := s.Outcome(ctx, key, 0)
			if err != nil || !ok || o.Token != store.FormatToken(keys...) {
				t.Errorf("%d shards, append %d: the outcome = %+v, %v, %v; want the token %q", shards, i, o, ok, err, store.FormatToken(keys...))
			}
		}
		// A stale second stream refuses the first stream's events too.
		_, err := s.Append(ctx, store.Append{Writes: []store.Write{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 4, Events: events(1)}}}, nil)
		if !errors.Is(err, store.ErrVersionConflict) {
			t.Errorf("%d shards: an append with a stale second stream = %v, want ErrVersionConflict", shards, err)
		}
		_, err = s.Append(ctx, store.Append{Writes: []store.Write{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 4}}}, nil)
		if !errors.Is(err, store.ErrVersionConflict) {
			t.Errorf("%d shards: an append with a stale second stream without events = %v, want ErrVersionConflict", shards, err)
		}
		// So does a stale stream whose row is checked after the other's was
		// written (cart/b after cart/a), with a callback or without: the
		// written row rolls back, and so does what the callback executed.
		if _, err := s.Pool().Exec(ctx, `CREATE TABLE IF NOT EXISTS refused (n int)`); err != nil {
			t.Fatal(err)
		}
		for _, inline := range []func(context.Context, store.Writer, []store.Record) error{nil,
			func(ctx context.Context, tx store.Writer, _ []store.Record) error {
				return postgres.ExecForTest(ctx, tx, `INSERT INTO refused VALUES (1)`)
			}} {
			_, err = s.Append(ctx, store.Append{Writes: []store.Write{
				{Stream: a, Expected: 2, Events: events(1)}, {Stream: b, Expected: 5, Events: events(1)}}}, inline)
			var kept int
			if qerr := s.Pool().QueryRow(ctx, `SELECT count(*) FROM refused`).Scan(&kept); qerr != nil {
				t.Fatal(qerr)
			}
			if !errors.Is(err, store.ErrVersionConflict) || kept != 0 {
				t.Errorf("%d shards: an append with a stale stream checked last = %v (rows of the callback: %d), want ErrVersionConflict and none", shards, err, kept)
			}
			for stream, want := range map[store.StreamRef]int{a: 3, b: 5} {
				if got, err := store.Collect(s.Load(ctx, stream, store.Range{})); err != nil || len(got) != want {
					t.Errorf("%d shards: %v has %d events, %v; want %d", shards, stream, len(got), err, want)
				}
			}
		}
		recs, err := s.Append(ctx, store.Append{Writes: []store.Write{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 5}}}, nil)
		if err != nil || len(recs) != 1 || recs[0].Version != 4 {
			t.Errorf("%d shards: the append after the refused ones = %v, %v; want version 4 of the first stream", shards, recs, err)
		}
	}
}

// An append whose command id is taken commits nothing, whether it has
// events or not, and leaves the outcome recorded under the id.
func TestAnAppendWithATakenCommandIDLeavesItsOutcome(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	a := store.StreamRef{Type: "cart", ID: "a"}
	event := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	keyed := func(expected uint64, events []store.NewEvent) store.Append {
		return store.Append{Writes: []store.Write{{Stream: a, Expected: expected, Events: events}},
			Outcome: &store.Outcome{Key: "k", Command: "x.v1.Do",
				Streams: []store.StreamVersion{{Stream: a, Version: expected + uint64(len(events))}}}}
	}
	if _, err := s.Append(ctx, keyed(0, event), nil); err != nil {
		t.Fatal(err)
	}
	first, ok, err := s.Outcome(ctx, "k", 0)
	if err != nil || !ok {
		t.Fatal(first, ok, err)
	}
	// The first two prepare the statements, which costs a round trip each.
	for i, events := range [][]store.NewEvent{event, nil, event, nil} {
		calls.calls.Store(0)
		_, err := s.Append(ctx, keyed(1, events), nil)
		if !errors.Is(err, store.ErrDuplicateCommand) {
			t.Fatalf("an append of %d events with a taken command id = %v, want ErrDuplicateCommand", len(events), err)
		}
		// The refusal carries the outcome recorded under the id.
		var taken *store.DuplicateCommandError
		if !errors.As(err, &taken) || taken.Outcome.Token != first.Token || taken.Outcome.Command != "x.v1.Do" ||
			len(taken.Outcome.Streams) != 1 || taken.Outcome.Streams[0] != first.Streams[0] {
			t.Errorf("the refusal = %#v, want it to carry the outcome %+v", err, first)
		}
		if n := calls.calls.Load(); i >= 2 && n != 1 {
			t.Errorf("an append of %d events with a taken command id used %d database calls, want 1", len(events), n)
		}
	}
	if o, ok, err := s.Outcome(ctx, "k", 0); err != nil || !ok || o.Token != first.Token || o.Streams[0].Version != 1 {
		t.Errorf("the outcome after the refused appends = %+v, %v, %v; want the first %+v", o, ok, err, first)
	}
	if got, err := store.Collect(s.Load(ctx, a, store.Range{})); err != nil || len(got) != 1 {
		t.Errorf("the stream has %d events, %v; want 1", len(got), err)
	}
}
