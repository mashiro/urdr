package postgres_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The outcome of a command on two streams names the last sequence of each
// shard it wrote to, whether the streams share a shard or not, as the token
// of its records does.
func TestTheOutcomeOfAnAppendToTwoStreamsNamesItsLastSequences(t *testing.T) {
	t.Parallel()
	for _, shards := range []int{1, 64} {
		ctx := t.Context()
		s := postgres.NewTestDatabase(postgrestest.Pool(t), postgres.WithShards(shards))
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		a, b := store.StreamRef{Type: "cart", ID: "b"}, store.StreamRef{Type: "cart", ID: "a"}
		if shards > 1 && store.Shard(a, shards) == store.Shard(b, shards) {
			t.Fatalf("the streams share a shard of %d, want two", shards)
		}
		events := func(n int) (out []store.NewEvent) {
			for range n {
				out = append(out, store.NewEvent{Case: "added", Data: []byte("x")})
			}
			return out
		}
		for i, c := range []struct{ na, nb int }{{2, 3}, {1, 0}, {0, 2}, {0, 0}} {
			va, vb := uint64(0), uint64(0)
			if i > 0 {
				va, vb = 2, 3
			}
			if i > 1 {
				va = 3
			}
			if i > 2 {
				vb = 5
			}
			key := fmt.Sprintf("k%d", i)
			recs, err := s.AppendBatch(ctx, postgres.Append{
				Writes: []postgres.StreamAppend{{Stream: a, Expected: va, Events: events(c.na)}, {Stream: b, Expected: vb, Events: events(c.nb)}},
				Outcome: &postgres.Outcome{Key: key, Command: "x.v1.Do", Streams: []postgres.StreamVersion{
					{Stream: a, Version: va + uint64(c.na), Events: uint64(c.na)}, {Stream: b, Version: vb + uint64(c.nb), Events: uint64(c.nb)}}},
			})
			if err != nil || len(recs) != c.na+c.nb {
				t.Fatalf("%d shards, append %d: %v, %v", shards, i, recs, err)
			}
			var last [2]uint64
			for j, r := range recs {
				want := a
				if j >= c.na {
					want = b
					last[1] = r.Seq
				} else {
					last[0] = r.Seq
				}
				if r.Stream != want {
					t.Errorf("%d shards, append %d: record %d is of %v, want %v", shards, i, j, r.Stream, want)
				}
			}
			o, ok, err := s.Outcome(ctx, key, 0)
			want := []postgres.StreamVersion{
				{Stream: a, Version: va + uint64(c.na), Events: uint64(c.na), Seq: last[0]},
				{Stream: b, Version: vb + uint64(c.nb), Events: uint64(c.nb), Seq: last[1]},
			}
			if err != nil || !ok || !slices.Equal(o.Streams, want) {
				t.Errorf("%d shards, append %d: the outcome = %+v, %v, %v; want the streams %+v", shards, i, o, ok, err, want)
			}
		}
		// A stale second stream refuses the first stream's events too.
		_, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 4, Events: events(1)}}})
		if !errors.Is(err, postgres.ErrVersionConflict) {
			t.Errorf("%d shards: an append with a stale second stream = %v, want ErrVersionConflict", shards, err)
		}
		_, err = s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 4}}})
		if !errors.Is(err, postgres.ErrVersionConflict) {
			t.Errorf("%d shards: an append with a stale second stream without events = %v, want ErrVersionConflict", shards, err)
		}
		_, err = s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{
			{Stream: a, Expected: 2, Events: events(1)}, {Stream: b, Expected: 5, Events: events(1)}}})
		if !errors.Is(err, postgres.ErrVersionConflict) {
			t.Fatal(err)
		}
		for stream, want := range map[store.StreamRef]int{a: 3, b: 5} {
			if got, err := store.Collect(s.Load(ctx, stream, store.Range{})); err != nil || len(got) != want {
				t.Errorf("%d shards: %v has %d events, %v; want %d", shards, stream, len(got), err, want)
			}
		}
		recs, err := s.AppendBatch(ctx, postgres.Append{Writes: []postgres.StreamAppend{
			{Stream: a, Expected: 3, Events: events(1)}, {Stream: b, Expected: 5}}})
		if err != nil || len(recs) != 1 || recs[0].Version != 4 {
			t.Errorf("%d shards: the append after the refused ones = %v, %v; want version 4 of the first stream", shards, recs, err)
		}
	}
}

// An append whose command id is taken commits nothing, whether it has
// events or not, and leaves the outcome recorded under the id.
func TestAnAppendWithATakenCommandIDLeavesItsOutcome(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	a := store.StreamRef{Type: "cart", ID: "a"}
	event := []store.NewEvent{{Case: "added", Data: []byte("x")}}
	keyed := func(expected uint64, events []store.NewEvent) postgres.Append {
		return postgres.Append{Writes: []postgres.StreamAppend{{Stream: a, Expected: expected, Events: events}},
			Outcome: &postgres.Outcome{Key: "k", Epoch: "e", Command: "x.v1.Do",
				Streams: []postgres.StreamVersion{{Stream: a, Version: expected + uint64(len(events)), Events: uint64(len(events))}}}}
	}
	if _, err := s.AppendBatch(ctx, keyed(0, event)); err != nil {
		t.Fatal(err)
	}
	first, ok, err := s.Outcome(ctx, "k", 0)
	if err != nil || !ok {
		t.Fatal(first, ok, err)
	}
	// The first two prepare the statements, which costs a round trip each.
	for i, events := range [][]store.NewEvent{event, nil, event, nil} {
		calls.calls.Store(0)
		_, err := s.AppendBatch(ctx, keyed(1, events))
		if !errors.Is(err, postgres.ErrDuplicateCommand) {
			t.Fatalf("an append of %d events with a taken command id = %v, want ErrDuplicateCommand", len(events), err)
		}
		// The refusal carries the outcome recorded under the id.
		var taken *postgres.DuplicateCommandError
		if !errors.As(err, &taken) || taken.Outcome.Epoch != "e" || taken.Outcome.Command != "x.v1.Do" ||
			len(taken.Outcome.Streams) != 1 || taken.Outcome.Streams[0] != first.Streams[0] {
			t.Errorf("the refusal = %#v, want it to carry the outcome %+v", err, first)
		}
		if n := calls.calls.Load(); i >= 2 && n != 1 {
			t.Errorf("an append of %d events with a taken command id used %d database calls, want 1", len(events), n)
		}
	}
	if o, ok, err := s.Outcome(ctx, "k", 0); err != nil || !ok || o.Epoch != "e" || o.Streams[0] != first.Streams[0] {
		t.Errorf("the outcome after the refused appends = %+v, %v, %v; want the first %+v", o, ok, err, first)
	}
	if got, err := store.Collect(s.Load(ctx, a, store.Range{})); err != nil || len(got) != 1 {
		t.Errorf("the stream has %d events, %v; want 1", len(got), err)
	}
}
