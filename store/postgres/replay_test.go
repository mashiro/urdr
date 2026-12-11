package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/store"
)

// What a replay's handlers execute is sent with the replay's next read of
// events: the statements cost no database call of their own.
func TestAReplaysStatementsAreSentWithItsNextRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE applied (stream text, version bigint, PRIMARY KEY (stream, version))`); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		a := keyedAppend(fmt.Sprint(i), 0, "", "added", "added")
		a.Outcome = nil
		if _, err := s.Append(ctx, a, nil); err != nil {
			t.Fatal(err)
		}
	}
	// A schema's statements are one Exec, which is sent as it is executed.
	reset := func(ctx context.Context, tx store.Tx) error {
		return tx.Exec(ctx, `DROP TABLE applied; CREATE TABLE applied (stream text, version bigint, PRIMARY KEY (stream, version))`)
	}
	replay := func(apply func(context.Context, store.Tx, []store.Record) error) (int64, error) {
		calls.calls.Store(0)
		err := s.Replay(ctx, "p", []string{"cart"}, nil, reset, apply)
		return calls.calls.Load(), err
	}
	without, err := replay(func(context.Context, store.Tx, []store.Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	with, err := replay(func(ctx context.Context, tx store.Tx, records []store.Record) error {
		for _, r := range records {
			if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1, $2)`, r.Stream.ID, int64(r.Version)); err != nil {
				return err
			}
		}
		// A read sees what was executed before it.
		var seen int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM applied WHERE stream = $1`, records[0].Stream.ID).Scan(&seen); err != nil {
			return err
		}
		if seen == 0 {
			return errors.New("a read in the replay saw none of its rows")
		}
		return tx.Exec(ctx, `UPDATE applied SET version = version WHERE stream = $1`, records[0].Stream.ID)
	})
	if err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 10 {
		t.Fatalf("the replay left %d rows, %v; want 10", rows, err)
	}
	// Each of the 5 batches of events sends what it executed before its read
	// and reads; what it executes after goes with the next shard's events,
	// and the last batch's is sent before COMMIT.
	const batches = 5
	if with > without+2*batches+1 {
		t.Fatalf("a replay executing 20 statements used %d database calls, %d without them; want at most %d", with, without, without+2*batches+1)
	}

	// A statement PostgreSQL refuses fails the Exec that executed it.
	var runs, failedAt int
	_, err = replay(func(ctx context.Context, tx store.Tx, records []store.Record) error {
		runs++
		for i, r := range records {
			for range 2 {
				if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1, $2)`, r.Stream.ID, int64(r.Version)); err != nil {
					failedAt = i + 1
					return fmt.Errorf("at %s version %d: %w", r.Stream.ID, r.Version, err)
				}
			}
		}
		return nil
	})
	var violation *pgconn.PgError
	if !errors.As(err, &violation) || violation.Code != "23505" || failedAt != 1 {
		t.Fatalf("a replay with a failing statement = %v, failing at record %d; want a unique violation at the first", err, failedAt)
	}
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 10 {
		t.Fatalf("the failed replay left %d rows, %v; want the 10 it found", rows, err)
	}
}

// What the handler of a retried event executes is sent together.
func TestARetriedEventsStatementsAreSentTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE applied (n bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := store.EventKey{Shard: records[0].Shard, Seq: records[0].Seq}
	retry := func(statements int) int64 {
		if _, err := s.Pool().Exec(ctx, `INSERT INTO urdr_skipped (name, shard, seq, error, recorded_at) VALUES ('p', $1, $2, '', now())`, key.Shard, int64(key.Seq)); err != nil {
			t.Fatal(err)
		}
		calls.calls.Store(0)
		if err := s.Retry(ctx, "p", key, func(ctx context.Context, tx store.Tx, _ store.Record) error {
			for i := range statements {
				if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1) ON CONFLICT DO NOTHING`, int64(i)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return calls.calls.Load()
	}
	without, with := retry(0), retry(4)
	if with > without+1 {
		t.Fatalf("a retry executing 4 statements used %d database calls, %d without them; want at most %d", with, without, without+1)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 4 {
		t.Fatalf("the retry left %d rows, %v; want 4", rows, err)
	}
}

// What the retry of a skipped reaction writes is sent together.
func TestARetriedReactionsWritesAreSentTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE applied (n bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := store.EventKey{Shard: records[0].Shard, Seq: records[0].Seq}
	retry := func(statements int) int64 {
		if _, err := s.Pool().Exec(ctx, `INSERT INTO urdr_skipped (name, shard, seq, error, recorded_at) VALUES ('r', $1, $2, '', now())`, key.Shard, int64(key.Seq)); err != nil {
			t.Fatal(err)
		}
		calls.calls.Store(0)
		if err := s.RetryReaction(ctx, "r", key, func(context.Context, store.Record) (func(context.Context, store.Writer) error, error) {
			return func(ctx context.Context, tx store.Writer) error {
				for i := range statements {
					if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1) ON CONFLICT DO NOTHING`, int64(i)); err != nil {
						return err
					}
				}
				return nil
			}, nil
		}); err != nil {
			t.Fatal(err)
		}
		return calls.calls.Load()
	}
	without, with := retry(0), retry(4)
	if with > without+1 {
		t.Fatalf("a retry writing 4 statements used %d database calls, %d without them; want at most %d", with, without, without+1)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 4 {
		t.Fatalf("the retry left %d rows, %v; want 4", rows, err)
	}
}
