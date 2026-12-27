package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store/postgres"
)

// lockedTables are the tables that a deletion or a restore locks, in the order
// in which every transaction takes them.
var lockedTables = []string{"urdr_grants", "urdr_cell_state", "urdr_streams", "urdr_deletions", "urdr_shards", "urdr_meta"}

// lockOrder returns the tables of lockedTables that work writes, in the order
// in which it takes them. Each one is locked until the work waits for it.
func (b *busyShard) lockOrder(work func() error) []string {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(b.t.Context(), 30*time.Second)
	defer cancel()
	cfg := b.pool.Config()
	cfg.MaxConns = int32(len(lockedTables)) + 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		b.t.Fatal(err)
	}
	defer pool.Close()
	held := map[string]pgx.Tx{}
	defer func() {
		for _, tx := range held {
			_ = tx.Rollback(context.Background())
		}
	}()
	for _, table := range lockedTables {
		tx, err := pool.Begin(ctx)
		if err != nil {
			b.t.Fatal(err)
		}
		held[table] = tx
		if _, err := tx.Exec(ctx, `LOCK TABLE `+table+` IN EXCLUSIVE MODE`); err != nil {
			b.t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- work() }()
	var order []string
	for {
		select {
		case err := <-done:
			if err != nil {
				b.t.Error(err)
			}
			return order
		default:
		}
		rows, _ := pool.Query(ctx, `SELECT DISTINCT relation::regclass::text FROM pg_locks
 WHERE NOT granted AND relation IS NOT NULL AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`)
		waits, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			b.t.Fatal(err)
		}
		for _, table := range waits {
			if tx := held[table]; tx != nil {
				order = append(order, table)
				delete(held, table)
				if err := tx.Rollback(ctx); err != nil {
					b.t.Fatal(err)
				}
			}
		}
	}
}

// Every transaction takes the tables of lockedTables in one order, so that none
// can deadlock with a deletion or a restore. PostgreSQL locks the tables of a
// statement in another order when it has its plan already, so each one here has
// run before on the same connection.
func TestWritersLockInOneOrder(t *testing.T) {
	t.Parallel()
	const grants, state, streams, deletions, shards = "urdr_grants", "urdr_cell_state", "urdr_streams", "urdr_deletions", "urdr_shards"
	start := func(b *busyShard, r v.StartSubscriberRequest_builder) error {
		_, err := b.StartSubscriber(b.t.Context(), r.Build())
		return err
	}
	pull := func(b *busyShard) *v.PullDeliveryResponse {
		d, err := b.PullDelivery(b.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail", MaxParked: 9}.Build())
		if err != nil || d.GetGrant().GetGrantId() == "" {
			b.t.Fatal(d, err)
		}
		return d
	}
	ack := func(b *busyShard, d *v.PullDeliveryResponse, fails, blocks bool) error {
		pos := d.GetGrant().GetRecords()[0].GetPosition()
		r := v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), ThroughPosition: pos}
		event := v.ParkedEvent_builder{Position: pos, Error: "no address"}.Build()
		if fails {
			r.Park, r.MaxRetries = []*v.ParkedEvent{event}, new(uint32(0))
		}
		if blocks {
			r.ThroughPosition, r.Blocked = "", event
		}
		_, err := b.Ack(b.t.Context(), r.Build())
		return err
	}
	decide := func(typ, id string, n int, events int) *v.CommitDecisionRequest {
		r := v.CommitDecisionRequest_builder{StreamType: typ, StreamId: id, Command: "add", CommandId: fmt.Sprint(id, n)}
		for range events {
			r.Events = append(r.Events, v.DecidedEvent_builder{EventCase: "added"}.Build())
		}
		return r.Build()
	}
	for name, tc := range map[string]struct {
		want []string
		// work prepares the nth run and returns what is measured.
		work func(b *busyShard, n int) func() error
	}{
		"a command writes to a stream": {[]string{streams, shards}, func(b *busyShard, _ int) func() error {
			return func() error { return b.add("good", 1) }
		}},
		"a command writes to two streams with a claim": {[]string{streams, shards}, func(b *busyShard, n int) func() error {
			return func() error {
				id := fmt.Sprint("pair", n)
				_, err := b.CommitAtomic(b.t.Context(), v.CommitAtomicRequest_builder{
					Decisions: []*v.CommitDecisionRequest{decide("cart", id, n, 1), decide("stock", id, n, 1)},
					Uniques:   []*v.UniqueChange{v.UniqueChange_builder{Namespace: "name", Claim: []string{id}}.Build()},
				}.Build())
				return err
			}
		}},
		"a command writes to one stream and reads another": {[]string{streams, deletions, shards}, func(b *busyShard, n int) func() error {
			return func() error {
				id := fmt.Sprint("reads", n)
				_, err := b.CommitAtomic(b.t.Context(), v.CommitAtomicRequest_builder{
					Decisions: []*v.CommitDecisionRequest{decide("cart", id, n, 1), decide("stock", id, n, 0)},
				}.Build())
				return err
			}
		}},
		"a command writes no event": {[]string{deletions}, func(b *busyShard, _ int) func() error { return b.reject }},
		"a delivery": {[]string{grants}, func(b *busyShard, _ int) func() error {
			return func() error {
				d := pull(b)
				_, err := b.RenewGrant(b.t.Context(), v.RenewGrantRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}.Build())
				return errors.Join(err, ack(b, d, false, false))
			}
		}},
		"a delivery before the start": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				_, err := b.PullDelivery(b.t.Context(), v.PullDeliveryRequest_builder{Subscriber: fmt.Sprint("new", n)}.Build())
				return err
			}
		}},
		"a worker parks an event": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			if err := b.add(fmt.Sprint("fails", n), 1); err != nil {
				b.t.Fatal(err)
			}
			d := pull(b)
			return func() error { return ack(b, d, true, false) }
		}},
		"an operator skips an event": {[]string{grants, state}, func(b *busyShard, _ int) func() error {
			// The event that the last run skipped is still the first.
			if err := ack(b, pull(b), false, false); err != nil {
				b.t.Fatal(err)
			}
			d := pull(b)
			if err := ack(b, d, false, true); err != nil {
				b.t.Fatal(err)
			}
			return func() error {
				_, err := b.SkipFailure(b.t.Context(), v.SkipFailureRequest_builder{Subscriber: "mail", Position: d.GetGrant().GetRecords()[0].GetPosition(), Actor: "test"}.Build())
				return err
			}
		}},
		"an operator pauses and resumes": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				_, err := b.PauseSubscriber(b.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: n%2 == 0}.Build())
				return err
			}
		}},
		"an operator pauses before the start": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				_, err := b.PauseSubscriber(b.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: fmt.Sprint("new", n), Paused: true}.Build())
				return err
			}
		}},
		"an operator sets a handler version": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				_, err := b.SetHandlerVersion(b.t.Context(), v.SetHandlerVersionRequest_builder{Subscriber: "mail", HandlerVersion: uint64(n + 1)}.Build())
				return err
			}
		}},
		"a subscriber starts": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				return start(b, v.StartSubscriberRequest_builder{Subscriber: fmt.Sprint("new", n), FromNow: new(true)})
			}
		}},
		"a group registers": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			name := fmt.Sprint("new", n)
			contract := v.GroupContract_builder{Handlers: []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "test.Event", Cases: []string{"added"}, ProcessingId: name}.Build()}}.Build()
			return func() error {
				return start(b, v.StartSubscriberRequest_builder{Subscriber: name, Contract: contract})
			}
		}},
		"a subscriber starts from another one": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			return func() error {
				return start(b, v.StartSubscriberRequest_builder{Subscriber: fmt.Sprint("new", n), FromSubscriber: new("mail")})
			}
		}},
		"a handler records a step": {[]string{state}, func(b *busyShard, _ int) func() error {
			return func() error { return b.step(b.t.Context(), "mail", "good") }
		}},
		"a handler records a step under its grant": {[]string{grants, state}, func(b *busyShard, n int) func() error {
			d := pull(b)
			pos := d.GetGrant().GetRecords()[0].GetPosition()
			return func() error {
				_, err := b.ApplyDelivery(b.t.Context(), v.ApplyDeliveryRequest_builder{SourceEpoch: b.Epoch(), Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), Position: pos, Changes: []*v.StateChange{
					cellstate.Put(cellstate.StepPrefix("mail", pos)+fmt.Sprint(n), n, cellstate.Any),
				}}.Build())
				return errors.Join(err, ack(b, d, false, false))
			}
		}},
		"a deletion ends a parked stream": {[]string{grants, state, streams, deletions}, func(b *busyShard, n int) func() error {
			id := "bad"
			if n > 0 {
				id = fmt.Sprint("worse", n)
				if err := b.add(id, 1); err != nil {
					b.t.Fatal(err)
				}
				// The new event is the last of the ones that mail has not read.
				d := pull(b)
				recs := d.GetGrant().GetRecords()
				if _, err := b.Ack(b.t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), MaxRetries: new(uint32(0)),
					Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: recs[len(recs)-1].GetPosition(), Error: "no address"}.Build()}}.Build()); err != nil {
					b.t.Fatal(err)
				}
			}
			return func() error {
				_, err := b.DeleteStream(b.t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id, IgnoredSubscribers: []string{"mail"}}.Build())
				return err
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBusyShard(t)
			cfg := b.pool.Config()
			cfg.MaxConns = 1
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			if b.Cell, err = postgres.NewCell(t.Context(), pool, postgres.WithShards(1)); err != nil {
				t.Fatal(err)
			}
			// The runs decide which events they get, so bad gets no retry.
			if _, err := b.pool.Exec(t.Context(), `UPDATE urdr_grants SET retry_at=NULL`); err != nil {
				t.Fatal(err)
			}
			for n := range 2 {
				if err := tc.work(b, n)(); err != nil {
					t.Fatal(err)
				}
			}
			if got := b.lockOrder(tc.work(b, 2)); !slices.Equal(got, tc.want) {
				t.Errorf("locks %s, want %s", strings.Join(got, ", "), strings.Join(tc.want, ", "))
			}
		})
	}
	t.Run("a restore", func(t *testing.T) {
		t.Parallel()
		b := newBusyShard(t)
		// It deletes nothing, and keeps commands out by the other tables.
		want := slices.DeleteFunc(slices.Clone(lockedTables), func(table string) bool { return table == deletions })
		if got := b.lockOrder(func() error { b.isolate(); return nil }); !slices.Equal(got, want) {
			t.Errorf("locks %s, want %s", strings.Join(got, ", "), strings.Join(want, ", "))
		}
	})
}
