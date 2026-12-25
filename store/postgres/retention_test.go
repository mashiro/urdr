package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestOutcomeRetention(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	if got := postgres.NewTestDatabase(pool).OutcomeRetention(); got != 0 {
		t.Errorf("default OutcomeRetention = %v, want 0 (forever)", got)
	}
	if got := postgres.NewTestDatabase(pool, postgres.WithOutcomeRetention(time.Hour)).OutcomeRetention(); got != time.Hour {
		t.Errorf("OutcomeRetention = %v, want 1h", got)
	}
}

// A command that waits past its decide_before for an earlier copy of itself
// must not take that copy's outcome, which expires at that time, for a
// forgotten one.
func TestAWaitForAnEarlierCopyDoesNotOutliveTheRequest(t *testing.T) {
	t.Parallel()
	for name, recorded := range map[string]bool{"committing": false, "locked": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			s := postgres.NewTestDatabase(postgrestest.Pool(t))
			if err := s.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			before := time.Now().Add(2 * time.Second)
			const insert = `INSERT INTO urdr_commands (key, expires_at) VALUES ('k', $1)`
			if recorded {
				if _, err := s.TestPool().Exec(ctx, insert, before); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := s.TestPool().Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if recorded {
				_, err = tx.Exec(ctx, `SELECT FROM urdr_commands WHERE key = 'k' FOR UPDATE`)
			} else {
				_, err = tx.Exec(ctx, insert, before)
			}
			if err != nil {
				t.Fatal(err)
			}
			stream := store.StreamRef{Type: "cart", ID: "a"}
			again := make(chan error, 1)
			go func() {
				_, err := s.AppendBatch(ctx, postgres.Append{
					Writes:  []postgres.StreamAppend{{Stream: stream, Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}},
					Outcome: &postgres.Outcome{Key: "k", Command: "x.v1.Do", DecideBefore: before, Expires: before, Streams: []postgres.StreamVersion{{Stream: stream, Version: 1, Events: 1}}},
				})
				again <- err
			}()
			for waiting := false; !waiting; {
				if err := s.TestPool().QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
 WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
			}
			if !time.Now().Before(before) {
				t.Fatal("the copy did not wait in time")
			}
			time.Sleep(time.Until(before) + 50*time.Millisecond)
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-again; !errors.Is(err, postgres.ErrDuplicateCommand) {
				t.Errorf("the copy after the wait = %v, want ErrDuplicateCommand", err)
			}
			var events int
			if err := s.TestPool().QueryRow(ctx, `SELECT count(*) FROM urdr_events`).Scan(&events); err != nil || events != 0 {
				t.Errorf("%d events, %v; want none", events, err)
			}
		})
	}
}

// The purge removes outcomes a minute after they expired and must not read the
// ones that are kept.
func TestThePurgeFindsExpiredOutcomesByTheirIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.NewTestDatabase(postgrestest.Pool(t))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestPool().Exec(ctx, `INSERT INTO urdr_commands (key, expires_at)
 SELECT 'k' || n, now() + n * interval '1 minute' FROM generate_series(-10, 20000) n`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TestPool().Exec(ctx, `ANALYZE urdr_commands`); err != nil {
		t.Fatal(err)
	}
	rows, err := s.TestPool().Query(ctx, `EXPLAIN `+postgres.PurgeOutcomesSQL)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if text := strings.Join(plan, "\n"); !strings.Contains(text, "Index Cond: (expires_at") {
		t.Errorf("the purge does not search urdr_commands_expires_at:\n%s", text)
	}
	if tag, err := s.TestPool().Exec(ctx, postgres.PurgeOutcomesSQL); err != nil || tag.RowsAffected() != 10 {
		t.Errorf("the purge removed %d outcomes, %v; want the 10 that expired a minute ago", tag.RowsAffected(), err)
	}
}
