package postgres_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// What a process does in the background whether or not it has work, joining
// its followers' workers and looking for due commands, is one database call
// each time, as a command is.
func TestBackgroundLooksAreOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	calls := &appendCalls{}
	cfg.ConnConfig.Tracer = calls
	// One connection, so that every statement is prepared after the first use.
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	counted := func(name string, run func() error) {
		t.Helper()
		calls.calls.Store(0)
		if err := run(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := calls.calls.Load(); got != 1 {
			t.Errorf("%s used %d database calls, want 1", name, got)
		}
	}
	heartbeat := func() error {
		members, err := s.HeartbeatWorker(ctx, "scope", store.Worker{ID: "a", Disabled: []int{2}}, time.Minute)
		if err == nil && (len(members) != 1 || members[0].ID != "a" || len(members[0].Disabled) != 1) {
			t.Errorf("members = %+v, want a with one disabled group", members)
		}
		return err
	}
	if err := heartbeat(); err != nil {
		t.Fatal(err)
	}
	counted("a heartbeat", heartbeat)
	counted("leaving", func() error {
		members, err := s.HeartbeatWorker(ctx, "scope", store.Worker{ID: "a"}, 0)
		if err == nil && len(members) != 0 {
			t.Errorf("members after leaving = %+v, want none", members)
		}
		return err
	})

	schedule := func(key string, due time.Time) {
		t.Helper()
		if err := s.Schedule(ctx, store.Scheduled{Key: key, Command: "run", Data: []byte("x"), Due: due}); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-time.Hour)
	for _, key := range []string{"warm-done", "warm-off", "done", "off"} {
		schedule(key, past)
	}
	schedule("later", time.Now().Add(time.Hour))
	var due []store.Scheduled
	look := func(limit, want int) func() error {
		return func() error {
			var next time.Duration
			var err error
			due, next, err = s.Due(ctx, limit)
			if err == nil && (len(due) != want || next < 0) {
				t.Errorf("Due = %d commands, next %v; want %d and the next one's delay", len(due), next, want)
			}
			return err
		}
	}
	if err := look(2, 2)(); err != nil {
		t.Fatal(err)
	}
	if err := s.Done(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.PutOff(ctx, due[1]); err != nil {
		t.Fatal(err)
	}
	counted("a look that finds commands due", look(10, 2))
	claimed := due
	counted("clearing a command", func() error { return s.Done(ctx, claimed[0]) })
	counted("putting a command off", func() error { return s.PutOff(ctx, claimed[1]) })
	counted("a look that finds none due", look(10, 0))
	left, err := s.Schedules(ctx, store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 3 {
		t.Errorf("%d commands left scheduled, want the 2 put off and the later one", len(left))
	}
}
