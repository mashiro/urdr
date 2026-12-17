package main

import (
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// interleave commits a competing transaction after the first attempt's
// reads and before FDB commits its writes. Count actual callback runs.
type interleave struct {
	fdb.Transactor
	attempts     int
	beforeCommit func()
}

func (i *interleave) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
	return i.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
		i.attempts++
		result, err := fn(tx)
		if err == nil && i.attempts == 1 {
			i.beforeCommit()
		}
		return result, err
	})
}

func TestLaneConflicts(t *testing.T) {
	a, b := pair(t, 2)
	checkLaneConflicts(t, a, b)
}

func TestWindowLaneConflicts(t *testing.T) {
	a, b := pair(t, 64)
	a.windowed, b.windowed = true, true
	checkLaneConflicts(t, a, b)
}

func checkLaneConflicts(t *testing.T, a, b *gateway) {
	ctx := t.Context()
	for _, id := range []string{"A", "B"} {
		if _, err := a.CommitDecision(ctx, decision(id, "cmd", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	req := v.PullRequest_builder{Subscriber: "one"}.Build()
	first, e := b.Pull(ctx, req)
	if e != nil {
		t.Fatal(e)
	}
	j := a.shard(first.GetRecords()[0].GetStreamId())
	turn := new(atomic.Uint64)
	turn.Store(uint64((j + a.shards - 1) % a.shards))
	a.turns.Store("one", turn)
	ack := func(p *v.PullResponse) {
		_, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "one", GrantId: p.GetGrantId()}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	probe := &interleave{Transactor: a.db, beforeCommit: func() { ack(first) }}
	a.db = probe
	next, err := a.Pull(ctx, req)
	if err != nil || a.shard(next.GetRecords()[0].GetStreamId()) == j {
		t.Fatal(next, err)
	}
	if probe.attempts != 1 {
		t.Fatalf("unselected ACK caused %d attempts", probe.attempts)
	}
	ack(next)
}

func TestConcurrentGrants(t *testing.T) {
	a, b := pair(t, 1)
	checkConcurrentGrants(t, a, b)
}

func TestWindowConcurrentGrants(t *testing.T) {
	a, b := pair(t, 64)
	a.windowed, b.windowed = true, true
	checkConcurrentGrants(t, a, b)
}

func checkConcurrentGrants(t *testing.T, a, b *gateway) {
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("A", "cmd", 0, 2)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, name := range []string{"one", "two", "three"} {
		wg.Go(func() {
			var wins atomic.Int64
			var race sync.WaitGroup
			for _, g := range []*gateway{a, b} {
				race.Go(func() {
					p, e := g.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
					if e != nil {
						t.Error(e)
						return
					}
					if p.GetGrantId() != "" {
						wins.Add(1)
						if len(p.GetRecords()) != 2 {
							t.Error(p)
						}
					}
				})
			}
			race.Wait()
			if wins.Load() != 1 {
				t.Errorf("%s got %d grants", name, wins.Load())
			}
		})
	}
	wg.Wait()
}

func TestSelectedLaneConflict(t *testing.T) {
	a, b := pair(t, 1)
	checkSelectedLaneConflict(t, a, b)
}

func TestWindowSelectedLaneConflict(t *testing.T) {
	a, b := pair(t, 64)
	a.windowed, b.windowed = true, true
	checkSelectedLaneConflict(t, a, b)
}

func checkSelectedLaneConflict(t *testing.T, a, b *gateway) {
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("A", "cmd", 0, 1)); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "one"}.Build()
	probe := &interleave{Transactor: a.db, beforeCommit: func() {
		winner, e := b.Pull(ctx, req)
		if e != nil || winner.GetGrantId() == "" {
			t.Fatal(winner, e)
		}
	}}
	a.db = probe
	loser, e := a.Pull(ctx, req)
	if e != nil || loser.GetGrantId() != "" || probe.attempts != 2 {
		t.Fatal(loser, e, probe.attempts)
	}
}

func TestCounterConflict(t *testing.T) {
	a, b := pair(t, 1)
	ctx := t.Context()
	probe := &interleave{Transactor: a.db, beforeCommit: func() {
		winner, e := b.CommitDecision(ctx, decision("B", "cmd", 0, 2))
		if e != nil || winner.GetToken() != b.position(0, 2) {
			t.Fatal(winner, e)
		}
	}}
	a.db = probe
	out, e := a.CommitDecision(ctx, decision("A", "cmd", 0, 3))
	if e != nil || out.GetToken() != a.position(0, 5) || probe.attempts != 2 {
		t.Fatal(out, e, probe.attempts)
	}
}

func TestSparseBacklog(t *testing.T) {
	a, _ := pair(t, 64)
	checkSparseBacklog(t, a)
}

func TestWindowSparseBacklog(t *testing.T) {
	a, _ := pair(t, 64)
	a.windowed = true
	checkSparseBacklog(t, a)
}

func checkSparseBacklog(t *testing.T, a *gateway) {
	ctx := t.Context()
	hot, cold := "A", "B"
	for _, id := range []string{hot, cold} {
		if _, err := a.CommitDecision(ctx, decision(id, "cmd", 0, 2*pageSize)); err != nil {
			t.Fatal(err)
		}
	}
	turn := new(atomic.Uint64)
	turn.Store(uint64((a.shard(hot) + 62) % 64))
	a.turns.Store("one", turn)
	for _, want := range []string{hot, cold} {
		p, e := a.Pull(ctx, v.PullRequest_builder{Subscriber: "one"}.Build())
		if e != nil || len(p.GetRecords()) != pageSize {
			t.Fatal(p, e)
		}
		if p.GetRecords()[0].GetStreamId() != want {
			t.Fatalf("wanted %s, got %s (%v)", want, p.GetRecords()[0].GetStreamId(), e)
		}
		if _, e = a.Ack(ctx, v.AckRequest_builder{Subscriber: "one", GrantId: p.GetGrantId()}.Build()); e != nil {
			t.Fatal(e)
		}
	}
}

// ambiguous returns a synthetic commit_unknown_result after a real commit.
// The next attempt uses the binding's ordinary OnError retry loop.
type ambiguous struct {
	fdb.Transactor
	attempts int
}

func (a *ambiguous) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
	return a.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
		a.attempts++
		result, err := fn(tx)
		if err == nil && a.attempts == 1 {
			if err = tx.Commit().Get(); err == nil {
				return nil, fdb.Error{Code: 1021}
			}
		}
		return result, err
	})
}

func TestCommitUnknown(t *testing.T) {
	a, b := pair(t, 1)
	probe := &ambiguous{Transactor: a.db}
	a.db = probe
	ctx := t.Context()
	r := decision("A", "cmd", 0, 3)
	out, e := a.CommitDecision(ctx, r)
	if e != nil || probe.attempts != 2 || !out.GetReplayed() || out.GetToken() != a.position(0, 3) {
		t.Fatal(out, e, probe.attempts)
	}
	next, e := b.CommitDecision(ctx, decision("B", "cmd", 0, 1))
	if e != nil || next.GetToken() != a.position(0, 4) {
		t.Fatal(next, e)
	}
	lookup, e := b.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamId: "A", CommandId: "cmd", Command: "add", Payload: r.GetPayload()}.Build())
	if e != nil || lookup.GetOutcome().GetToken() != out.GetToken() {
		t.Fatal(lookup, e)
	}
}

func TestWindowPrefixConflict(t *testing.T) {
	for _, kind := range []string{"history", "log"} {
		t.Run(kind, func(t *testing.T) {
			a, b := pair(t, 64)
			a.windowed = true
			ctx := t.Context()
			if _, e := a.CommitDecision(ctx, decision("A", "cmd", 0, 1)); e != nil {
				t.Fatal(e)
			}
			// Start just past A so that only the second wave can select it.
			turn := new(atomic.Uint64)
			turn.Store(uint64(a.shard("A")))
			a.turns.Store("one", turn)
			key := a.key("history", "A", 1)
			if kind == "log" {
				key = a.key("log", a.shard("A"), 1)
			}
			race := &interleave{Transactor: a.db, beforeCommit: func() {
				if _, e := b.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(key); return nil, nil }); e != nil {
					t.Fatal(e)
				}
			}}
			a.db = race
			_, e := a.Pull(ctx, v.PullRequest_builder{Subscriber: "one"}.Build())
			if connect.CodeOf(e) != connect.CodeDataLoss || race.attempts != 2 {
				t.Fatal(e, race.attempts)
			}
		})
	}
}
