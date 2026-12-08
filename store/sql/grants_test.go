package sql_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
)

// consoleGrants are what docs/API.md §9 grants the role the console
// connects to PostgreSQL as, with the default adapter: the list for
// store/postgres, and what the default adapter needs beside it. Change
// the two together.
var consoleGrants = []string{
	`GRANT SELECT ON urdr_events, urdr_gone, urdr_projections, urdr_reactors, urdr_paused, urdr_skipped,
	    urdr_failures, urdr_registry, urdr_requests, urdr_schedule TO %s`,
	`GRANT INSERT, UPDATE ON urdr_projections, urdr_requests TO %s`,
	`GRANT INSERT ON urdr_skipped, urdr_paused TO %s`,
	`GRANT DELETE ON urdr_failures, urdr_schedule, urdr_paused TO %s`,
	`GRANT SELECT ON urdr_log, urdr_resumes TO %s`,
	`GRANT UPDATE ON urdr_failures, urdr_resumes TO %s`,
	`GRANT INSERT, UPDATE ON urdr_reactors TO %s`,
}

// The role docs/API.md §9 describes can do, on the default adapter with
// PostgreSQL's dialect, what the console does: read the status, the
// events and the requests, and resume, skip, pause, request and
// unschedule. It cannot append an event.
func TestTheConsolesRoleCanDoWhatTheConsoleDoes(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	pool := postgrestest.Pool(t)
	open := func(pool *pgxpool.Pool) *urdrsql.Store {
		db := stdlib.OpenDBFromPool(pool)
		t.Cleanup(func() { _ = db.Close() })
		return urdrsql.New(db, postgres.Dialect)
	}
	owner := open(pool)
	if err := owner.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	role := "urdr_admin_" + hex.EncodeToString(b)
	if _, err := pool.Exec(ctx, `CREATE ROLE `+role); err != nil {
		var pe *pgconn.PgError
		if errors.As(err, &pe) && pe.Code == "42501" {
			t.Skipf("the server named by URDR_TEST_POSTGRES_URL lets the tests create no role: %v", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP OWNED BY `+role)
		_, _ = pool.Exec(context.Background(), `DROP ROLE `+role)
	})
	for _, grant := range consoleGrants {
		if _, err := pool.Exec(ctx, fmt.Sprintf(grant, role)); err != nil {
			t.Fatal(err)
		}
	}
	cfg := pool.Config()
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, `SET ROLE `+role)
		return err
	}
	as, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(as.Close)
	console := open(as)

	// What the application left: events, a reactor failing on one, two
	// projections stopped on one, a scheduled command and what it
	// registered.
	var first uint64
	for i, id := range []string{"a", "b"} {
		records, err := owner.Append(ctx, write(id, 0), store.Inline{})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = records[0].Position
		}
	}
	if err := owner.Seed(ctx, "mailer", []string{"mailer"}, false); err != nil {
		t.Fatal(err)
	}
	// A transaction running elsewhere on the server can hold the events
	// back for a moment, and a stop on an event that is not the next
	// read is not recorded.
	for _, f := range []struct{ reactor, name string }{{"mailer", "mailer"}, {"", "ledger"}, {"", "totals"}} {
		for {
			got, _, err := owner.ReportFailure(ctx, f.reactor, store.Failure{Name: f.name, Position: first, Error: "down", Stopped: f.reactor == ""})
			if err != nil {
				t.Fatal(err)
			}
			if got.Name != "" {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if err := owner.Schedule(ctx, store.Scheduled{Key: "k", Command: "test.v1.Command", Data: []byte{1}, Due: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := owner.Register(ctx, []store.RegistryEntry{{Kind: store.KindStreamType, Name: "account", Digest: "d", Data: []byte{1}, Version: "v"}}); err != nil {
		t.Fatal(err)
	}

	var request uint64
	var entries []store.RegistryEntry
	for _, op := range []struct {
		what string
		do   func() error
	}{
		{"skipping the event a reactor fails on", func() error { return console.SkipReaction(ctx, "mailer", "mailer", first, "ops") }},
		{"pausing a reactor", func() error { return console.Pause(ctx, "mailer", "ops") }},
		{"resuming a reactor", func() error { return console.Unpause(ctx, "mailer", "ops") }},
		// One that has not run yet has no row of urdr_reactors.
		{"pausing a reactor nothing is recorded for", func() error { return console.Pause(ctx, "new", "ops") }},
		{"resuming it", func() error { return console.Unpause(ctx, "new", "ops") }},
		{"resuming a projection", func() error { return console.Resume(ctx, "ledger", "ops") }},
		{"skipping the event a projection stopped on", func() error { return console.SkipFailed(ctx, "totals", first, "ops") }},
		{"requesting a rebuild", func() (err error) {
			request, err = console.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "ledger", Actor: "ops"})
			return err
		}},
		{"canceling the request", func() error { return console.CancelRequest(ctx, request) }},
		{"unscheduling a command", func() error { return console.CancelScheduled(ctx, "k", "ops") }},
		{"reading which reactors are paused", func() error { _, err := console.Paused(ctx); return err }},
		{"reading the failures", func() error { _, err := console.Failures(ctx); return err }},
		{"reading how far a reactor is", func() error { _, err := console.Progress(ctx, "mailer"); return err }},
		{"reading what was skipped", func() error { _, err := console.Skipped(ctx, "mailer"); return err }},
		{"reading the requests", func() error { _, err := console.Requests(ctx, store.RequestFilter{}); return err }},
		{"reading what is scheduled", func() error { _, err := console.Schedules(ctx, store.ScheduleFilter{}); return err }},
		{"counting what is overdue", func() error { _, err := console.Overdue(ctx); return err }},
		{"reading what the application registered", func() (err error) { entries, err = console.Registry(ctx); return err }},
		{"reading what describes it", func() error { return console.RegistryData(ctx, entries) }},
		{"reading the log", func() error { _, _, err := console.ReadAfter(ctx, 0, 10); return err }},
		{"reading the log after an event", func() error { _, _, err := console.ReadAfter(ctx, first, 10); return err }},
		{"reading the latest events", func() error { _, err := console.ReadLatest(ctx, 10); return err }},
		{"reading an event", func() error { _, err := console.Event(ctx, first); return err }},
		{"reading a stream", func() error {
			for _, err := range console.Load(ctx, store.StreamRef{Type: "account", ID: "a"}, store.Range{}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{"listing the streams", func() error { _, err := console.Streams(ctx, store.StreamFilter{}); return err }},
		{"reading the activity", func() error {
			_, err := console.Activity(ctx, time.Now().Add(-time.Hour), time.Minute, 10)
			return err
		}},
		{"listening for what changed", func() error {
			// For a few of the adapter's looks at the database.
			lctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			if err := console.Listen(lctx, func(coord.Notice) {}); !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return nil
		}},
	} {
		if err := op.do(); err != nil {
			t.Errorf("%s as the console's role: %v", op.what, err)
		}
	}
	if _, err := console.Append(ctx, write("c", 0), store.Inline{}); err == nil {
		t.Error("the console's role appended an event")
	}
}
