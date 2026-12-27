package postgres_test

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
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

// The purge reads few of the outcomes that stay, whatever PostgreSQL knows about the
// table: those that expire later or never, and those of effects, which another purge
// looks at.
func TestThePurgeReadsFewOutcomesThatStay(t *testing.T) {
	t.Parallel()
	const many = 20000
	for _, stay := range []struct{ name, columns string }{
		{"later", `now() + interval '1 hour' + n * interval '1 minute', NULL`},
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

// The purge reads a bounded number of rows, however many outcomes the Cell keeps. It
// does not depend on what PostgreSQL knows about the tables, which a restore can leave
// outdated.
func TestThePurgeReadsFewRows(t *testing.T) {
	t.Parallel()
	const many = 20000
	for _, statistics := range []string{"no", "outdated", "current"} {
		t.Run(statistics+" statistics", func(t *testing.T) {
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
			exec := execOn(t, pool)
			for _, table := range []string{"urdr_commands", "urdr_cell_state"} {
				exec(`ALTER TABLE ` + table + ` SET (autovacuum_enabled = false)`)
			}
			if statistics == "outdated" {
				exec(`ANALYZE`)
			}
			exec(`INSERT INTO urdr_commands (key, epoch, event_shard, event_seq, processing_id) SELECT 'c.' || n, 'e', 0, 1, 'kept' FROM generate_series(1, $1) n`, many)
			exec(`INSERT INTO urdr_commands (key, expires_at) SELECT 'c.other' || n, now() - interval '2 hours' FROM generate_series(1, $1) n`, many)
			exec(`INSERT INTO urdr_commands (key, epoch, event_shard, event_seq, processing_id, event_done, expires_at)
 SELECT 'c.done' || n, 'e', 0, 1, 'nobody', true, now() - interval '1 hour' FROM generate_series(1, 100) n`)
			if statistics == "current" {
				exec(`ANALYZE`)
			}
			before := rowsRead(t, pool)
			if n, err := postgres.PurgeEffects(ctx, c); err != nil || n != 100 {
				t.Fatalf("the purge looked at %d outcomes, %v, want 100", n, err)
			}
			if rows := rowsRead(t, pool) - before; rows == 0 || rows > many/4 {
				t.Errorf("the purge read %d rows beside %d that stay", rows, many)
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
