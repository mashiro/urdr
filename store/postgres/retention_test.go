package postgres_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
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

// The purge removes outcomes a minute after they expired. It reads few of the ones
// that stay, whatever PostgreSQL knows about the table: those that expire later or
// never, and those of effects, which another purge looks at.
func TestThePurgeReadsFewOutcomesThatStay(t *testing.T) {
	t.Parallel()
	const many = 20000
	for _, stay := range []struct{ name, columns string }{
		{"later", `now() + (n - 1) * interval '1 minute', NULL`}, // One has just expired.
		{"for good", `NULL, NULL`},
		{"as effects", `now() - interval '1 hour', 'handler'`},
	} {
		for _, statistics := range []string{"no", "outdated", "current"} {
			t.Run(stay.name+" with "+statistics+" statistics", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				pool := postgrestest.Pool(t, 1) // The connection has the counters of its reads.
				c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1))
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				exec := execOn(t, pool)
				exec(`ALTER TABLE urdr_commands SET (autovacuum_enabled = false)`)
				if statistics == "outdated" { // They say that all outcomes can go.
					exec(`INSERT INTO urdr_commands (key, expires_at) SELECT 'c.gone' || n, now() - interval '1 hour' FROM generate_series(1, $1) n`, many)
					exec(`ANALYZE urdr_commands`)
					// Until PostgreSQL also skips what the index still has of them.
					for reads := many; reads > many/100; {
						before := rowsRead(t, pool)
						if _, err := postgres.PurgeOutcomes(ctx, c); err != nil {
							t.Fatal(err)
						}
						reads = rowsRead(t, pool) - before
					}
				}
				exec(`INSERT INTO urdr_commands (key, expires_at, processing_id) SELECT 'c.stays' || n, `+stay.columns+` FROM generate_series(1, $1) n`, many)
				exec(`INSERT INTO urdr_commands (key, expires_at) SELECT 'c.goes' || n, now() - interval '1 hour' FROM generate_series(1, 100) n`)
				if statistics == "current" {
					exec(`ANALYZE urdr_commands`)
				}
				before := rowsRead(t, pool)
				if n, err := postgres.PurgeOutcomes(ctx, c); err != nil || n != 100 {
					t.Fatalf("the purge removed %d outcomes, %v, want 100", n, err)
				}
				if rows := rowsRead(t, pool) - before; rows == 0 || rows > many/4 {
					t.Errorf("the purge read %d rows beside %d that stay", rows, many)
				} else {
					t.Logf("read %d rows", rows)
				}
			})
		}
	}
}

// execOn returns a function that runs a statement or fails the test.
func execOn(t *testing.T, pool *pgxpool.Pool) func(q string, args ...any) {
	return func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), q, args...); err != nil {
			t.Fatal(err)
		}
	}
}

// rowsRead returns how many rows the only connection of the pool has read.
func rowsRead(t *testing.T, pool *pgxpool.Pool) (rows int) {
	t.Helper()
	execOn(t, pool)(`SELECT pg_stat_force_next_flush()`)
	if err := pool.QueryRow(t.Context(), `SELECT (SELECT sum(seq_tup_read) FROM pg_stat_user_tables WHERE relname LIKE 'urdr%')
 + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE relname LIKE 'urdr%')`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// The purge reads a bounded number of rows, however many sends wait, whether their
// owner is there or not. It does not depend on what PostgreSQL knows about the tables,
// which a restore can leave outdated.
func TestThePurgeReadsFewRows(t *testing.T) {
	t.Parallel()
	const many = 20000
	for _, waiting := range []string{"stuck", "free"} {
		for _, statistics := range []string{"no", "outdated", "current"} {
			t.Run(waiting+" with "+statistics+" statistics", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				pool := postgrestest.Pool(t, 1) // The connection has the counters of its reads.
				c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1), postgres.WithOutcomeRetention(time.Hour))
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"known", "new"} {
					if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
						t.Fatal(err)
					}
				}
				exec := execOn(t, pool)
				for _, table := range []string{"urdr_commands", "urdr_waiting_sends", "urdr_cell_state"} {
					exec(`ALTER TABLE ` + table + ` SET (autovacuum_enabled = false)`)
				}
				if statistics == "outdated" {
					exec(`ANALYZE`)
				}
				exec(`INSERT INTO urdr_processors VALUES ('stuck', 'known'), ('free', 'new')`)
				exec(`INSERT INTO urdr_waiting_groups VALUES ('stuck', 'e', '{known}'), ('free', 'e', '{known}')`)
				exec(`INSERT INTO urdr_commands (key, epoch, event_shard, event_seq, processing_id, send_key, restored) SELECT 'c.' || n, 'e', 0, 1, $1, 's' || n, true FROM generate_series(1, $2) n`, waiting, many)
				exec(`INSERT INTO urdr_commands (key, expires_at) SELECT 'c.other' || n, now() - interval '2 hours' FROM generate_series(1, $1) n`, many)
				exec(`INSERT INTO urdr_waiting_sends SELECT $1, 'e', 'c.' || n FROM generate_series(1, $2) n`, waiting, many)
				// These are done, so the purge looks for their records too.
				exec(`INSERT INTO urdr_commands (key, epoch, event_shard, event_seq, processing_id, send_key, event_done, expires_at)
 SELECT 'c.done' || n, 'e', 0, 1, 'nobody', 'done' || n, true, now() - interval '1 hour' FROM generate_series(1, 100) n`)
				exec(`INSERT INTO urdr_cell_state SELECT 0, id || n, 1, '' FROM unnest(ARRAY['s', 'done']) id, generate_series(1, $1) n`, many)
				if statistics == "current" {
					exec(`ANALYZE`)
				}
				before := rowsRead(t, pool)
				want := map[string]int{"stuck": 100, "free": 512}[waiting]
				if n, err := postgres.PurgeEffects(ctx, c); err != nil || n != want {
					t.Fatalf("the purge looked at %d outcomes, %v, want %d", n, err, want)
				}
				if rows := rowsRead(t, pool) - before; rows == 0 || rows > many/4 {
					t.Errorf("the purge read %d rows beside %d that wait", rows, many)
				} else {
					t.Logf("read %d rows", rows)
				}
			})
		}
	}
}

// A process that keeps outcomes for 10 seconds reads one of a process that
// keeps them for an hour. A prepared request makes the outcome stay longer when
// it needs that, and never shorter.
func TestAPreparedRequestKeepsAnOutcomeOfAnotherRetention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	open := func(retention time.Duration) urdr.Cell {
		c, err := postgres.NewCell(ctx, pool, postgres.WithOutcomeRetention(retention))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	former, next := open(time.Hour), open(10*time.Second)
	if err := former.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := former.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ before, stays time.Duration }{
		{10 * time.Second, time.Hour}, {3 * time.Hour, 3 * time.Hour}, {time.Hour, 3 * time.Hour}, {0, 0}, {5 * time.Hour, 0},
	} {
		r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Prepared: true}.Build()
		if c.before > 0 {
			r.SetDecideBefore(timestamppb.New(start.Add(c.before)))
		}
		if out, err := next.LookupDecision(ctx, r); err != nil || !out.HasOutcome() {
			t.Fatalf("lookup with %v left = %v, %v", c.before, out, err)
		}
		var expires *time.Time
		if err := pool.QueryRow(ctx, `SELECT expires_at FROM urdr_commands`).Scan(&expires); err != nil {
			t.Fatal(err)
		}
		if c.stays == 0 && expires != nil || c.stays > 0 && (expires == nil || expires.Sub(start.Add(c.stays)).Abs() > time.Minute) {
			t.Errorf("after a request with %v left the outcome expires at %v, want %v after the start", c.before, expires, c.stays)
		}
	}
}

// The outcome that a prepared request has read can go before the Cell keeps it,
// and the command can be decided again meanwhile. The request must not be
// answered with the former decision then.
func TestAPreparedRequestKeepsOnlyTheOutcomeItHasRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	stream := store.StreamRef{Type: "cart", ID: "a"}
	commit := func(t *testing.T, c urdr.Cell, expected uint64) {
		t.Helper()
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: stream.Type, StreamId: stream.ID, Command: "add", CommandId: "k", ExpectedVersion: expected,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
		if err != nil || out.GetReplayed() {
			t.Fatalf("commit = %v, %v", out, err)
		}
	}
	for name, change := range map[string]struct {
		sql   string
		again bool
	}{
		"removed":       {`DELETE FROM urdr_commands`, false},
		"decided again": {`UPDATE urdr_commands SET expires_at = now() - interval '1 second'`, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pool := postgrestest.Pool(t)
			c, err := postgres.NewCell(ctx, pool, postgres.WithOutcomeRetention(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			commit(t, c, 0)
			err = postgres.HoldOutcome(ctx, c, stream, v.LookupDecisionRequest_builder{CommandId: "k", Prepared: true}.Build(), func() {
				if _, err := pool.Exec(ctx, change.sql); err != nil {
					t.Fatal(err)
				}
				if change.again {
					commit(t, c, 1)
				}
			})
			if connect.CodeOf(err) != connect.CodeUnavailable {
				t.Errorf("keeping the former outcome = %v, want Unavailable", err)
			}
			var forever int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_commands WHERE expires_at IS NULL`).Scan(&forever); err != nil || forever != 0 {
				t.Errorf("%d outcomes stay for ever, %v; want none", forever, err)
			}
		})
	}
}

// The database keeps times in microseconds, and a request can name one between
// two of them. An outcome that already stays long enough must not be written
// again for each repetition.
func TestAnOutcomeThatStaysLongEnoughIsNotWrittenAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithOutcomeRetention(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	before := timestamppb.New(time.Now().Add(time.Hour).Truncate(time.Microsecond).Add(500 * time.Nanosecond))
	for name, prepared := range map[string]bool{"decided for the request": true, "found by the request": false} {
		t.Run(name, func(t *testing.T) {
			commit := func(prepared bool) *v.CommitDecisionResponse {
				t.Helper()
				r := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: name, Command: "add", CommandId: name, Prepared: prepared,
					Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
				if prepared {
					r.SetDecideBefore(before)
				}
				out, err := c.CommitDecision(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			lookup := func() {
				t.Helper()
				out, err := c.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: name, Command: "add", CommandId: name,
					Prepared: true, DecideBefore: before}.Build())
				if err != nil || !out.HasOutcome() {
					t.Fatalf("lookup = %v, %v", out, err)
				}
			}
			row := func() (written string, expires time.Time) {
				t.Helper()
				if err := pool.QueryRow(ctx, `SELECT xmin::text, expires_at FROM urdr_commands WHERE stream_id = $1`, name).Scan(&written, &expires); err != nil {
					t.Fatal(err)
				}
				return written, expires
			}
			commit(prepared)
			if !prepared {
				lookup()
			}
			first, expires := row()
			if expires.Before(before.AsTime()) {
				t.Errorf("the outcome expires %v before the end of its request", before.AsTime().Sub(expires))
			}
			lookup()
			if again, _ := row(); again != first {
				t.Error("a lookup wrote the outcome again")
			}
			if !commit(true).GetReplayed() {
				t.Error("the command was decided again")
			}
			if again, _ := row(); again != first {
				t.Error("a repetition wrote the outcome again")
			}
		})
	}
}

// The outcome of an effect stays until its handler is done with the event,
// however long that takes.
func TestThePurgeKeepsTheOutcomeOfAnEffectThatWaits(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1), postgres.WithOutcomeRetention(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	handler := func(id string) *v.GroupContract {
		return v.GroupContract_builder{Revision: 1, Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{ProcessingId: id, StreamType: "cart", EventUnion: "shop.v1.Event", Cases: []string{"added"}}.Build()}}.Build()
	}
	contract := handler("receipt")
	for name, g := range map[string]*v.GroupContract{"mail": contract, "other": handler("copy")} {
		_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: g}.Build())
		must(err)
	}
	events := map[string]*v.EffectSource{}
	source := func(name, handler string) {
		t.Helper()
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: name, Command: "add", CommandId: name,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
		must(err)
		events[name] = v.EffectSource_builder{Position: tokens.End(t, out.GetToken()), ProcessingId: handler}.Build()
	}
	settle := func(want int, park bool) {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "mail", ContractId: cellstate.ContractID(contract), MaxParked: 1}.Build())
		must(err)
		if n := len(d.GetGrant().GetRecords()); n != want {
			t.Fatalf("got %d events, want %d", n, want)
		}
		ack := v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}.Build()
		if park {
			ack.SetPark([]*v.ParkedEvent{v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()})
		}
		_, err = c.Ack(ctx, ack)
		must(err)
	}
	source("done", "receipt")
	source("of a handler that no Action had", "former")
	settle(2, false)
	source("parked", "receipt")
	settle(1, true)
	// The retry is due after 100 ms. In a slow test it would come before the event that
	// is not delivered yet, so it waits until the subscriber is resumed.
	_, err = pool.Exec(ctx, `UPDATE urdr_grants SET retry_at = now() + interval '1 day' WHERE name = 'mail'`)
	must(err)
	source("not delivered", "receipt")
	for name, at := range events {
		_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "sent", StreamId: name, Command: "send", CommandId: name,
			Rejection: []byte("no"), Effect: at}.Build())
		must(err)
	}
	purge := func(looked int, left ...string) {
		t.Helper()
		if n, err := postgres.PurgeEffects(ctx, c); err != nil || n != looked {
			t.Errorf("the purge looked at %d outcomes, %v, want %d", n, err, looked)
		}
		for name, at := range events {
			r := v.LookupDecisionRequest_builder{StreamType: "sent", StreamId: name, Command: "send", CommandId: name, Effect: at}.Build()
			out, err := c.LookupDecision(ctx, r)
			if err != nil || out.HasOutcome() != slices.Contains(left, name) {
				t.Errorf("the outcome of the event that is %s = %v, %v, want it only for %v", name, out, err, left)
			}
		}
	}
	expire := func() {
		t.Helper()
		_, err := pool.Exec(ctx, `UPDATE urdr_commands SET expires_at = now() - interval '61 seconds' WHERE processing_id IS NOT NULL`)
		must(err)
	}
	move := func(owner string) {
		t.Helper()
		_, err := pool.Exec(ctx, `UPDATE urdr_processors SET subscriber = $1 WHERE processing_id = 'receipt'`, owner)
		must(err)
	}
	// A process without a grant can still have an attempt, so what is done stays
	// for the retention once more.
	expire()
	purge(4, "done", "of a handler that no Action had", "parked", "not delivered")
	purge(0, "done", "of a handler that no Action had", "parked", "not delivered")
	expire()
	purge(4, "parked", "not delivered")
	settle(1, false)
	expire()
	purge(2, "parked", "not delivered")
	// The Action that gets the handler has not passed the event.
	move("other")
	expire()
	purge(2, "parked", "not delivered")
	move("mail")
	expire()
	purge(2, "parked", "not delivered")
	expire()
	purge(2, "parked")
	for _, paused := range []bool{true, false} { // Resuming retries it.
		_, err = c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: paused}.Build())
		must(err)
	}
	settle(1, false)
	expire()
	purge(1, "parked")
	expire()
	purge(1)
}

// A Cell with many expired outcomes of commands still looks at those of effects.
func TestTheOutcomesOfCommandsDoNotHoldUpThoseOfEffects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1), postgres.WithOutcomeRetention(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO urdr_commands (key, expires_at, event_shard, event_seq, processing_id)
 SELECT 'c.k' || n, now() - interval '1 hour', NULL, NULL, NULL FROM generate_series(1, 5000) n
 UNION ALL SELECT 'c.effect', now() - interval '1 hour', 0, 1, 'mail'`); err != nil {
		t.Fatal(err)
	}
	// The first command of a process has it remove what is expired.
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "a", Rejection: []byte("no")}.Build()); err != nil {
		t.Fatal(err)
	}
	var commands int
	var looked bool
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE key LIKE 'c.k%'), bool_or(event_done) FROM urdr_commands`).Scan(&commands, &looked); err != nil {
		t.Fatal(err)
	}
	if commands != 5000-4096 || !looked {
		t.Errorf("one cleanup left %d outcomes of commands and looked at the effect = %v, want %d and true", commands, looked, 5000-4096)
	}
}

// Sends that wait for an owner which never comes, more than one cleanup looks at,
// hold up neither the ones whose owner is there nor the other outcomes.
func TestWaitingSendsHoldUpNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1), postgres.WithOutcomeRetention(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"known", "new"} {
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{
		`INSERT INTO urdr_processors VALUES ('stuck', 'known'), ('free', 'new'), ('early', 'registered without lanes')`,
		`INSERT INTO urdr_waiting_groups VALUES ('stuck', 'e', '{known}'), ('free', 'e', '{known}'), ('early', 'e', '{}'), ('nobody', 'e', '{}')`,
		`INSERT INTO urdr_commands (key, epoch, event_shard, event_seq, processing_id, restored)
 SELECT 'c.' || id || n, 'e', 0, 1, id, true FROM unnest(ARRAY['stuck', 'early', 'nobody']) id, generate_series(1, 600) n UNION ALL SELECT 'c.free', 'e', 0, 1, 'free', true`,
		`INSERT INTO urdr_waiting_sends SELECT processing_id, epoch, key FROM urdr_commands`,
		`INSERT INTO urdr_commands (key, expires_at, event_shard, event_seq, processing_id) VALUES ('c.other', now() - interval '1 hour', 0, 1, 'gone')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := postgres.PurgeEffects(ctx, c); err != nil || n != 1 {
		t.Fatalf("the purge looked at %d outcomes, %v, want only the other one", n, err)
	}
	var waits, groups int
	var free, other bool
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM urdr_waiting_sends), bool_or(expires_at IS NOT NULL) FILTER (WHERE key='c.free'), bool_or(event_done) FILTER (WHERE key='c.other'),
 (SELECT count(*) FROM urdr_waiting_groups) FROM urdr_commands`).Scan(&waits, &free, &other, &groups); err != nil {
		t.Fatal(err)
	}
	if waits != 1800 || !free || !other || groups != 3 {
		t.Errorf("%d sends of %d groups wait, the free one ends = %v, the other one was looked at = %v", waits, groups, free, other)
	}
}

// The outcome of an effect that was recorded with a retention goes also when the
// process that looks at it has none. One that a restore put back then stays.
func TestAProcessWithoutARetentionKeepsWhatWasRestored(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(ctx, pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO urdr_commands (key, expires_at, event_shard, event_seq, processing_id, restored)
 VALUES ('c.recorded', now(), 0, 1, 'gone', false), ('c.restored', now(), 0, 1, 'gone', true)`); err != nil {
		t.Fatal(err)
	}
	for _, looked := range []int{2, 1, 0} {
		if _, err := pool.Exec(ctx, `UPDATE urdr_commands SET expires_at = now() - interval '61 seconds' WHERE expires_at IS NOT NULL`); err != nil {
			t.Fatal(err)
		}
		if n, err := postgres.PurgeEffects(ctx, c); err != nil || n != looked {
			t.Fatalf("the purge looked at %d outcomes, %v, want %d", n, err, looked)
		}
	}
	var left []string
	if err := pool.QueryRow(ctx, `SELECT array_agg(key) FROM urdr_commands WHERE expires_at IS NULL OR expires_at > now() - interval '1 day'`).Scan(&left); err != nil || !slices.Equal(left, []string{"c.restored"}) {
		t.Errorf("left %v, %v, want the restored one", left, err)
	}
}
