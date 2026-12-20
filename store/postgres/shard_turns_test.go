package postgres_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
)

// Appends of one process to different streams of one shard take turns: each
// is one round trip, where appends sent at once would have PostgreSQL refuse
// all but one for the shard's sequence and be sent again.
func TestAppendsOfAProcessToOneShardAreNotSentAgain(t *testing.T) {
	t.Parallel()
	const writers, each = 8, 20
	for _, kind := range []string{"alone", "with a command id", "with an inline callback"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			s, calls := tracedStore(t)
			// Streams of one shard, one for each writer.
			var ids []string
			for i := 0; len(ids) < writers; i++ {
				id := fmt.Sprint(i)
				if store.Shard(store.StreamRef{Type: "cart", ID: id}, store.DefaultShards) == 0 {
					ids = append(ids, id)
				}
			}
			calls.calls.Store(0)
			var wg sync.WaitGroup
			for w, id := range ids {
				wg.Go(func() {
					for i := range each {
						a := keyedAppend(id, uint64(i), fmt.Sprintf("%d/%d", w, i), "added")
						var inline func(context.Context, store.Writer, []store.Record) error
						switch kind {
						case "alone":
							a.Outcome = nil
						case "with an inline callback":
							inline = func(context.Context, store.Writer, []store.Record) error { return nil }
						}
						if _, err := s.Append(ctx, a, inline); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			if got := calls.calls.Load(); got != writers*each {
				t.Errorf("%d appends took %d round trips", writers*each, got)
			}
		})
	}
}

// An append that leaves its stream without an event moves no shard's
// sequence and waits for no turn: it finishes while an append of events to
// the same shard is held up.
func TestAnAppendWithoutEventsWaitsForNoTurn(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	var ids []string
	for i := 0; len(ids) < 3; i++ {
		id := fmt.Sprint(i)
		if store.Shard(store.StreamRef{Type: "cart", ID: id}, store.DefaultShards) == 0 {
			ids = append(ids, id)
		}
	}
	if _, err := s.Append(ctx, keyedAppend(ids[0], 0, "first", "added"), nil); err != nil {
		t.Fatal(err)
	}
	// The shard's sequence is locked, so an append of events waits in
	// PostgreSQL with its turn.
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT seq FROM urdr_shards WHERE shard = 0 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	held := make(chan error, 1)
	go func() {
		_, err := s.Append(ctx, keyedAppend(ids[1], 0, "held", "added"), nil)
		held <- err
	}()
	// Until PostgreSQL shows the append waiting for the row.
	for waiting := false; !waiting; {
		if err := s.Pool().QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
 WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%urdr_shards%')`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.Append(ctx, keyedAppend(ids[2], 0, "no events"), nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("an append without events waited for the shard's turn")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-held; err != nil {
		t.Fatal(err)
	}
}
