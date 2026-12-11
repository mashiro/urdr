package postgres_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// timerStore opens a migrated store that counts its rolled back transactions
// and its database calls.
func timerStore(t *testing.T) (*postgres.Store, *rollbacks, *appendCalls) {
	t.Helper()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	rb, calls := &rollbacks{}, &appendCalls{}
	cfg.ConnConfig.Tracer = both{rb, calls}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	return s, rb, calls
}

type both struct {
	rb    *rollbacks
	calls *appendCalls
}

func (b both) TraceQueryStart(ctx context.Context, c *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	return b.calls.TraceQueryStart(b.rb.TraceQueryStart(ctx, c, d), c, d)
}
func (both) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (b both) TraceBatchStart(ctx context.Context, c *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	return b.calls.TraceBatchStart(ctx, c, d)
}
func (b both) TraceBatchQuery(ctx context.Context, c *pgx.Conn, d pgx.TraceBatchQueryData) {
	b.calls.TraceBatchQuery(ctx, c, d)
}
func (both) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func timerOf(r store.Record) string { return store.TimerName("mailer", "x.v1.Do", r.Stream.ID) }

func scheduleFor(r store.Record) *store.Scheduled {
	return &store.Scheduled{Key: "k/" + r.Key().String(), Command: "x.v1.Do", Data: []byte("x"), Due: time.Now().Add(time.Hour)}
}

// The rounds of a reactor that change timers of their own do not conflict:
// a timer change reads nothing. Each stream's first event schedules its
// timer and its second cancels it, on fresh tables and again after ANALYZE.
func TestTimerChangesOfDifferentTimersDoNotConflict(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, rb, _ := timerStore(t)
	for pass := range 2 {
		shards := map[int16]bool{}
		for version := range 2 {
			for i := range 200 {
				ref := store.StreamRef{Type: "cart", ID: fmt.Sprintf("%d-%d", pass, i)}
				recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: uint64(version),
					Events: []store.NewEvent{{Case: "added", Data: []byte("x")}}}}}, nil)
				if err != nil {
					t.Fatal(err)
				}
				shards[recs[0].Shard] = true
			}
		}
		rb.n.Store(0)
		var rounds atomic.Int64
		var wg sync.WaitGroup
		for sh := range shards {
			wg.Go(func() {
				for {
					read, _, _, err := s.ReactShard(ctx, "mailer", sh, 1, func(_ context.Context, recs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
						r := recs[0]
						return 1, func(ctx context.Context, tx store.Writer) error {
							c := store.TimerChange{Timer: timerOf(r), Key: r.Key(), StoredAt: r.StoredAt}
							if r.Version == 1 {
								c.Schedule = scheduleFor(r)
							}
							return s.ChangeTimer(ctx, tx, c)
						}, nil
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
			t.Errorf("pass %d: %d rounds rolled back %d times, want 400 rounds and no rollback", pass, rounds.Load(), rb.n.Load())
		}
		if left, err := s.Schedules(ctx, store.ScheduleFilter{}); err != nil || len(left) != 0 {
			t.Errorf("pass %d: %d timers are scheduled after each was cancelled, %v; want none", pass, len(left), err)
		}
		if n, err := s.Overdue(ctx); err != nil || n != 0 {
			t.Errorf("pass %d: %d overdue after each timer was cancelled, %v; want none", pass, n, err)
		}
		// What a cancellation leaves is gone once the due commands are claimed.
		if due, _, err := s.Due(ctx, 1000); err != nil || len(due) != 0 {
			t.Errorf("pass %d: %d commands due, %v; want none of the cancelled timers", pass, len(due), err)
		}
		var rows int
		if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_schedule`).Scan(&rows); err != nil || rows != 0 {
			t.Errorf("pass %d: %d schedule rows left, %v; want none", pass, rows, err)
		}
		if _, err := s.Pool().Exec(ctx, `ANALYZE`); err != nil {
			t.Fatal(err)
		}
	}
}

// A timer change is one statement in the reaction's progress transaction,
// and a later schedule of a timer replaces the earlier one.
func TestATimerChangeIsOneStatement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _, calls := timerStore(t)
	ref := store.StreamRef{Type: "cart", ID: "1"}
	recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "a", Data: []byte("x")}, {Case: "b", Data: []byte("x")}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range recs {
		calls.calls.Store(0)
		_, done, _, err := s.ReactShard(ctx, "mailer", recs[0].Shard, 1, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			r := rs[0]
			return 1, func(ctx context.Context, tx store.Writer) error {
				return s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timerOf(r), Key: r.Key(), StoredAt: r.StoredAt, Schedule: scheduleFor(r)})
			}, nil
		})
		if err != nil || done != 1 {
			t.Fatalf("round %d: %d done, %v", i, done, err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("round %d with a timer change used %d database calls, want 2", i, n)
		}
	}
	got, err := s.Schedules(ctx, store.ScheduleFilter{})
	if err != nil || len(got) != 1 || got[0].Key != "k/"+recs[1].Key().String() || got[0].Timer != timerOf(recs[0]) {
		t.Fatalf("schedules = %+v, %v; want the second event's schedule alone", got, err)
	}
}

// A schedule whose key another timer holds takes that timer's place, as it
// did when a timer change deleted before it inserted.
func TestATimerChangeTakesAKeyAnotherTimerHolds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _, _ := timerStore(t)
	ref := store.StreamRef{Type: "cart", ID: "1"}
	recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "a", Data: []byte("x")}, {Case: "b", Data: []byte("x")}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	timers := []string{"mailer/x.v1.Do/old", "mailer/x.v1.Do/new"}
	for i := range recs {
		_, done, _, err := s.ReactShard(ctx, "mailer", recs[0].Shard, 1, func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			r := rs[0]
			return 1, func(ctx context.Context, tx store.Writer) error {
				return s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timers[i], Key: r.Key(), StoredAt: r.StoredAt,
					Schedule: &store.Scheduled{Key: "same", Command: "x.v1.Do", Data: []byte("x"), Due: time.Now().Add(time.Hour)}})
			}, nil
		})
		if err != nil || done != 1 {
			t.Fatalf("round %d: %d done, %v", i, done, err)
		}
	}
	got, err := s.Schedules(ctx, store.ScheduleFilter{})
	if err != nil || len(got) != 1 || got[0].Key != "same" || got[0].Timer != timers[1] {
		t.Fatalf("schedules = %+v, %v; want the key under the new timer alone", got, err)
	}
}

// Between changes of one timer from different shards at the same time, the
// higher shard's is the newer one, whatever the order they arrive in; the
// time is compared as PostgreSQL stores it, in microseconds.
func TestTimerChangesAtTheSameTimeAreOrderedByShard(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _, _ := timerStore(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 123456500, time.UTC)
	change := func(timer string, shard int16, at time.Time, key string) {
		t.Helper()
		err := s.Migrate(ctx, func(ctx context.Context, tx store.Tx) error {
			return s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timer, Key: store.EventKey{Shard: shard, Seq: 1}, StoredAt: at,
				Schedule: &store.Scheduled{Key: key, Command: "x.v1.Do", Data: []byte("x"), Due: time.Now().Add(time.Hour)}})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	scheduled := func(timer string) string {
		t.Helper()
		got, err := s.Schedules(ctx, store.ScheduleFilter{})
		if err != nil {
			t.Fatal(err)
		}
		for _, sc := range got {
			if sc.Timer == timer {
				return sc.Key
			}
		}
		return ""
	}
	change("r/x.v1.Do/up", 1, at, "low")
	change("r/x.v1.Do/up", 2, at.Add(-300*time.Nanosecond), "high")
	if got := scheduled("r/x.v1.Do/up"); got != "high" {
		t.Errorf("after shard 1 then shard 2 in one microsecond the schedule is %q, want the higher shard's", got)
	}
	change("r/x.v1.Do/down", 2, at, "down-high")
	change("r/x.v1.Do/down", 1, at.Add(300*time.Nanosecond), "down-low")
	if got := scheduled("r/x.v1.Do/down"); got != "down-high" {
		t.Errorf("after shard 2 then shard 1 in one microsecond the schedule is %q, want the higher shard's", got)
	}
	change("r/x.v1.Do/down", 0, at.Add(time.Millisecond), "later")
	if got := scheduled("r/x.v1.Do/down"); got != "later" {
		t.Errorf("a later change from a lower shard left %q, want it to win", got)
	}
}
