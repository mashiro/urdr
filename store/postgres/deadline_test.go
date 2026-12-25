package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// aheadPool opens a new database whose clock_timestamp a test can put ahead.
// The function reads the lead from a sequence, whose value no snapshot hides.
func aheadPool(t *testing.T) (*pgxpool.Pool, func(time.Duration)) {
	t.Helper()
	base := postgrestest.Pool(t)
	if _, err := base.Exec(t.Context(), `CREATE SCHEMA test_clock;
CREATE SEQUENCE test_clock.ahead MINVALUE 0 START 0;
CREATE FUNCTION test_clock.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS
 'SELECT pg_catalog.clock_timestamp() + (SELECT last_value FROM test_clock.ahead) * interval ''1 second'''`); err != nil {
		t.Fatal(err)
	}
	cfg := base.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = "test_clock, public, pg_catalog"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, func(d time.Duration) {
		if _, err := base.Exec(t.Context(), `SELECT setval('test_clock.ahead', $1)`, int64(d/time.Second)); err != nil {
			t.Error(err)
		}
	}
}

func TestNothingIsDecidedAfterItExpired(t *testing.T) {
	t.Parallel()
	celltest.RunDeadline(t, func(t *testing.T, clock func() time.Time) celltest.Deadline {
		pool, ahead := aheadPool(t)
		c, err := postgres.NewClockedCell(t.Context(), pool, clock)
		if err != nil {
			t.Fatal(err)
		}
		return celltest.Deadline{Cell: c, Ahead: ahead}
	})
}

// An attempt can pass the check of its time and then wait in PostgreSQL. Its
// commit is certain only when its transaction has ended, also when its caller
// is gone.
func TestNothingIsDecidedAfterItExpiredBesideAWaitingAttempt(t *testing.T) {
	t.Parallel()
	for n, shape := range celltest.Shapes {
		for _, end := range []string{"commits", "caller-leaves", "is-killed"} {
			if n > 0 && end != "commits" {
				continue
			}
			t.Run(shape.Name+"-"+end, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				pool, ahead := aheadPool(t)
				cfg := pool.Config()
				cfg.MaxConns = 1
				one, err := pgxpool.NewWithConfig(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(one.Close)
				slow, err := postgres.NewClockedCell(ctx, one, time.Now)
				if err != nil {
					t.Fatal(err)
				}
				other, err := postgres.NewClockedCell(ctx, pool, func() time.Time { return time.Now().Add(2 * cellatomic.ClockSkew) })
				if err != nil {
					t.Fatal(err)
				}
				before := time.Now().Add(20 * time.Second)
				// The connection prepares its statements for the first command,
				// and would wait for the lock below before the next one starts.
				if _, err := shape.Commit(ctx, slow, "warm", before); err != nil {
					t.Fatal(err)
				}
				lock, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = lock.Rollback(context.WithoutCancel(ctx)) }()
				if _, err := lock.Exec(ctx, `LOCK TABLE urdr_deleted IN ACCESS EXCLUSIVE MODE`); err != nil {
					t.Fatal(err)
				}
				caller, leave := context.WithCancel(ctx)
				defer leave()
				attempt := make(chan error, 1)
				go func() {
					_, err := shape.Commit(caller, slow, "k", before)
					attempt <- err
				}()
				waiting := waitingAttempt(t, pool)
				ahead(2 * cellatomic.ClockSkew)
				if end == "caller-leaves" {
					leave()
					if err := <-attempt; err == nil {
						t.Fatal("the attempt of a caller that left succeeded")
					}
				}
				told := 0
				for _, ask := range asks(shape, other, "k", before) {
					found, err := ask()
					// PostgreSQL may have canceled the attempt with its caller.
					if canceled := end == "caller-leaves" && ended(t, pool, waiting); canceled && !found && cellatomic.ReasonOf(err) == cellatomic.ResendExpiredReason {
						told++
						continue
					}
					if err == nil || found || cellatomic.ReasonOf(err) != cellatomic.ResendUndecidedReason {
						t.Errorf("beside an attempt that may commit: found = %v, %v; want no final answer", found, err)
					}
				}
				if end == "is-killed" {
					if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, waiting); err != nil {
						t.Fatal(err)
					}
				}
				if err := lock.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
				if end == "commits" {
					if err := <-attempt; err != nil {
						t.Fatal(err)
					}
				}
				waitForEnd(t, pool, waiting)
				expired := 0
				for _, ask := range asks(shape, other, "k", before) {
					found, err := ask()
					switch {
					case cellatomic.ReasonOf(err) == cellatomic.ResendExpiredReason:
						expired++
					case err != nil || !found:
						t.Errorf("after the attempt: found = %v, %v", found, err)
					}
				}
				if end == "commits" && expired != 0 || end == "is-killed" && expired != 2 || expired == 1 || told > 0 && expired != 2 {
					t.Errorf("%d of 2 callers were told that the request has expired, and %d before", expired, told)
				}
			})
		}
	}
}

func asks(s celltest.Shape, c urdr.Cell, id string, before time.Time) []func() (bool, error) {
	return []func() (bool, error){
		func() (bool, error) { return s.Lookup(context.Background(), c, id, before) },
		func() (bool, error) { return s.Commit(context.Background(), c, id, before) },
	}
}

// waitingAttempt waits until a transaction that has written an outcome waits
// for a lock, and returns its process.
func waitingAttempt(t *testing.T, pool *pgxpool.Pool) (pid int32) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		err := pool.QueryRow(t.Context(), `SELECT COALESCE((SELECT w.pid FROM pg_locks w JOIN pg_locks h USING (pid)
 WHERE NOT w.granted AND h.granted AND h.mode = 'RowExclusiveLock' AND h.relation = 'urdr_commands'::regclass), 0)`).Scan(&pid)
		if err != nil {
			t.Fatal(err)
		}
		if pid != 0 {
			return pid
		}
	}
	t.Fatal("no attempt waits")
	return 0
}

func waitForEnd(t *testing.T, pool *pgxpool.Pool, pid int32) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !ended(t, pool, pid); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the attempt never ends")
		}
	}
}

// ended reports whether the process has no transaction.
func ended(t *testing.T, pool *pgxpool.Pool, pid int32) (over bool) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1 AND xact_start IS NOT NULL)`, pid).Scan(&over); err != nil {
		t.Fatal(err)
	}
	return over
}

// A claim that waited past its time for another transaction is late, also when
// that one takes its own claim back.
func TestAClaimThatWaitedIsLate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, ahead := aheadPool(t)
	c, err := postgres.NewClockedCell(ctx, pool, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := postgres.NewClockedCell(ctx, pool, func() time.Time { return time.Now().Add(2 * cellatomic.ClockSkew) })
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(20 * time.Second)
	for _, shape := range celltest.Shapes {
		t.Run(shape.Name, func(t *testing.T) {
			ahead(0)
			// The key is a hash, so take it from an outcome of the same request.
			id := "k-" + shape.Name
			if _, err := shape.Commit(ctx, c, id, before); err != nil {
				t.Fatal(err)
			}
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			var key string
			if err := pool.QueryRow(ctx, `DELETE FROM urdr_commands RETURNING key`).Scan(&key); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `TRUNCATE urdr_streams, urdr_events`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO urdr_commands (key) VALUES ($1)`, key); err != nil {
				t.Fatal(err)
			}
			attempt := make(chan error, 1)
			go func() {
				_, err := shape.Commit(ctx, c, id, before)
				attempt <- err
			}()
			waitingAttempt(t, pool)
			ahead(2 * cellatomic.ClockSkew)
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-attempt; cellatomic.ReasonOf(err) != cellatomic.ResendUndecidedReason {
				t.Errorf("the attempt after its time: %v, want %s", err, cellatomic.ResendUndecidedReason)
			}
			for _, ask := range asks(shape, other, id, before) {
				if found, err := ask(); found || cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
					t.Errorf("found = %v, %v; want that the request has expired", found, err)
				}
			}
			var rows int
			if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM urdr_commands) + (SELECT count(*) FROM urdr_events)`).Scan(&rows); err != nil || rows != 0 {
				t.Errorf("%d rows are left, %v", rows, err)
			}
		})
	}
}

// An attempt can take over the row of a command that was forgotten. The row is
// then there before the attempt is decided.
func TestAnAttemptOnAForgottenOutcomeIsNotOver(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, ahead := aheadPool(t)
	other, err := postgres.NewClockedCell(ctx, pool, func() time.Time { return time.Now().Add(2 * cellatomic.ClockSkew) })
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(20 * time.Second)
	shape := celltest.Shapes[1]
	if _, err := shape.Commit(ctx, mustOpen(t, pool), "k", before); err != nil {
		t.Fatal(err)
	}
	const forget = `UPDATE urdr_commands SET expires_at = now() - interval '5 minutes', command = 'other' RETURNING key`
	var key string
	if err := pool.QueryRow(ctx, forget).Scan(&key); err != nil {
		t.Fatal(err)
	}
	ahead(2 * cellatomic.ClockSkew)
	want := func(reason string) {
		t.Helper()
		for _, ask := range asks(shape, other, "k", before) {
			if found, err := ask(); found || cellatomic.ReasonOf(err) != reason {
				t.Errorf("found = %v, %v; want %q", found, err, reason)
			}
		}
	}
	want(cellatomic.ResendExpiredReason)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_commands (key) VALUES ($1) ON CONFLICT (key) DO UPDATE SET recorded_at = EXCLUDED.recorded_at`, key); err != nil {
		t.Fatal(err)
	}
	want(cellatomic.ResendUndecidedReason)
}

// Without the last word of the database there is no final answer.
func TestNoFinalAnswerWithoutTheDatabase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, ahead := aheadPool(t)
	late := func() time.Time { return time.Now().Add(2 * cellatomic.ClockSkew) }
	mustOpen(t, pool)
	before := time.Now().Add(20 * time.Second)
	shape := celltest.Shapes[0]
	c, err := postgres.NewClockedCell(ctx, pool, late)
	if err != nil {
		t.Fatal(err)
	}
	for _, seconds := range []time.Duration{0, 30, 70} {
		ahead(seconds * time.Second)
		for _, ask := range asks(shape, c, "k", before) {
			if found, err := ask(); found || cellatomic.ReasonOf(err) != cellatomic.ResendUndecidedReason {
				t.Errorf("the clock of the database is %d s ahead: found = %v, %v", seconds, found, err)
			}
		}
	}
	ahead(2 * cellatomic.ClockSkew)
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["role"] = "pg_read_all_data"
	reads, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reads.Close)
	if _, err := pool.Exec(ctx, `GRANT USAGE ON SCHEMA test_clock TO pg_read_all_data`); err != nil {
		t.Fatal(err)
	}
	readOnly, err := postgres.NewClockedCell(ctx, reads, late)
	if err != nil {
		t.Fatal(err)
	}
	for _, ask := range asks(shape, readOnly, "k", before) {
		if found, err := ask(); found || err == nil || cellatomic.ReasonOf(err) != "" {
			t.Errorf("without the right to write: found = %v, %v; want a failure of the storage", found, err)
		}
	}
	for _, ask := range asks(shape, c, "k", before) {
		if found, err := ask(); found || cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
			t.Errorf("found = %v, %v; want that the request has expired", found, err)
		}
	}
}

func mustOpen(t *testing.T, pool *pgxpool.Pool) urdr.Cell {
	t.Helper()
	c, err := postgres.NewClockedCell(t.Context(), pool, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestErasedProof(t *testing.T) {
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), pool)
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckErasedProof(t, c, func(_, _ string) {
		if _, err := pool.Exec(t.Context(), "DELETE FROM urdr_commands"); err != nil {
			t.Fatal(err)
		}
	})
}
