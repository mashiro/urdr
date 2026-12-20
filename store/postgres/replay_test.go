package postgres_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr/store/postgres"

	"github.com/mashiro/urdr/store"
)

// What a replay's handlers execute is sent with the replay's next read of
// events: the statements cost no database call of their own.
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
					if err := postgres.ExecForTest(ctx, tx, `INSERT INTO applied VALUES ($1) ON CONFLICT DO NOTHING`, int64(i)); err != nil {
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
