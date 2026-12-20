package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/routing"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestMovePartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cells := map[string]*postgres.Store{"a": a, "b": b}
	open := func() *postgres.Partitions {
		p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := open()
	for _, id := range []string{"hot", "other"} {
		if _, err := p.ResolveRoute(ctx, "carts", id, "a"); err != nil {
			t.Fatal(err)
		}
	}
	router := routing.New(p, "carts", cells)
	if got, err := router.Resolve(ctx, "hot"); err != nil || got != a {
		t.Fatal(got, err)
	}
	cmd := keyedAppend("hot", 0, "k", "added", "updated")
	old, err := a.Append(ctx, cmd, func(ctx context.Context, _ store.Writer, records []store.Record) error {
		if records[0].Seq == 0 {
			return store.ErrUnconfirmed
		}
		// A concurrent mover cannot take the source fence until commit.
		_, err := a.Pool().Exec(ctx, "SELECT FROM urdr_partitions WHERE stream_id='hot' FOR UPDATE NOWAIT")
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "55P03" {
			return errors.New("writer did not hold the partition lock")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := cmd.Writes[0].Stream
	fast := keyedAppend("hot", 2, "", "next")
	fast.Outcome = nil
	if _, err := b.Append(ctx, cmd, nil); err == nil {
		t.Fatal("unassigned destination accepted command")
	}
	m := postgres.Move{Key: "hot", From: "a", To: "b"}
	for i := 0; i < 4; i++ {
		done, err := open().Advance(ctx, m)
		if err != nil || done != (i == 3) {
			t.Fatalf("phase %d: %v %v", i, done, err)
		}
		if i >= 1 {
			if _, err := a.Append(ctx, fast, nil); err == nil {
				t.Fatal("old owner accepted append")
			}
			if err := a.Delete(ctx, ref, nil); err == nil {
				t.Fatal("old owner deleted history")
			}
			if i < 3 {
				if _, err := b.Append(ctx, fast, nil); err == nil {
					t.Fatal("write before activation")
				}
				if _, err := router.Resolve(ctx, "hot"); err == nil {
					t.Fatal("served fenced key")
				}
			}
		}
		if _, err := a.Append(ctx, keyedAppend("other", uint64(i), "other"+string(rune('a'+i)), "ok"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Move(ctx, m); err != nil {
		t.Fatal(err)
	}
	if got, err := router.Resolve(ctx, "hot"); err != nil || got != b {
		t.Fatal("stale route", err)
	}
	if _, err := b.Append(ctx, cmd, nil); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("duplicate: %v", err)
	}
	src, _ := a.Source(ctx)
	outcome, ok, err := b.Outcome(ctx, "k", 0)
	if err != nil || !ok || outcome.Token != store.ScopePosition(src, old[1].Key().String()) {
		t.Fatalf("outcome = %+v %v", outcome, err)
	}
	fresh, err := b.Append(ctx, fast, nil)
	if err != nil || fresh[0].Version != 3 || fresh[0].Seq != 1 {
		t.Fatalf("append: %v %v", fresh, err)
	}
	var n int
	for r, err := range b.Load(ctx, ref, store.Range{}) {
		n++
		if err != nil || r.Version != uint64(n) || (n <= 2 && r.Source != src) {
			t.Fatalf("history = %+v %v", r, err)
		}
	}
	if n != 3 {
		t.Fatalf("history length %d", n)
	}
	_, _, loaded, err := b.LoadFromSnapshot(ctx, ref, "v", 0)
	if err != nil || len(loaded) != 3 {
		t.Fatalf("fold: %v %v", loaded, err)
	}

	c := postgrestest.Open(t)
	cells["c"] = c
	p = open()
	if err := p.Move(ctx, postgres.Move{Key: "hot", From: "b", To: "a"}); err == nil {
		t.Fatal("reused retired destination")
	}
	if err := p.Move(ctx, postgres.Move{Key: "hot", From: "b", To: "c"}); err != nil {
		t.Fatal(err)
	}
	replayed, ok, err := c.Outcome(ctx, "k", 0)
	if err != nil || !ok || replayed.Token != outcome.Token {
		t.Fatalf("second move changed position: %+v %v", replayed, err)
	}
	second, _ := b.Source(ctx)
	_, _, loaded, err = c.LoadFromSnapshot(ctx, ref, "v", 0)
	if err != nil || len(loaded) != 3 || loaded[0].Source != src || loaded[2].Source != second {
		t.Fatalf("second move lost history: %+v %v", loaded, err)
	}
}

func TestRebalanceIntoNewCell(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "item"), nil); err != nil {
			t.Fatal(err)
		}
	}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", map[string]*postgres.Store{"a": a, "b": b})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := p.Plan(ctx, "b", 2)
	if err != nil || len(plan) != 2 {
		t.Fatalf("plan: %+v %v", plan, err)
	}
	if _, err := p.Advance(ctx, plan[0]); err != nil {
		t.Fatal(err)
	}
	moved, err := p.Rebalance(ctx, "b", 10)
	if err != nil || len(moved) != 3 {
		t.Fatalf("rebalance: %+v %v", moved, err)
	}
	if again, err := p.Plan(ctx, "b", 10); err != nil || len(again) != 0 {
		t.Fatalf("already balanced: %v %v", again, err)
	}
	for _, m := range moved {
		if _, err := b.Append(ctx, keyedAppend(m.Key, 1, m.Key+"-new", "more"), nil); err != nil {
			t.Fatal(err)
		}
	}
}

// A deferred failure occurs after the source fence commits but before the
// target's staging transaction commits. Both endpoints must fail closed.
func TestResumeAfterFailedStagingCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cells := map[string]*postgres.Store{"a": a, "b": b}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.ResolveRoute(ctx, "carts", "hot", "a"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Append(ctx, keyedAppend("hot", 0, "k", "created"), nil); err != nil {
		t.Fatal(err)
	}
	pool := postgres.Pool(b)
	if _, err := pool.Exec(ctx, `CREATE FUNCTION fail_stage() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'staging commit failed'; END $$;
 CREATE CONSTRAINT TRIGGER fail_stage AFTER UPDATE ON urdr_partitions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_stage()`); err != nil {
		t.Fatal(err)
	}
	m := postgres.Move{Key: "hot", From: "a", To: "b"}
	if err = p.Move(ctx, m); err == nil || !strings.Contains(err.Error(), "staging commit failed") {
		t.Fatalf("commit: %v", err)
	}
	for _, c := range []*postgres.Store{a, b} {
		if _, err = c.Append(ctx, keyedAppend("hot", 1, "new", "item"), nil); err == nil {
			t.Fatal("unfenced writer")
		}
	}
	if _, err = pool.Exec(ctx, "DROP TRIGGER fail_stage ON urdr_partitions"); err != nil {
		t.Fatal(err)
	}
	next, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Move(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Append(ctx, keyedAppend("hot", 1, "new", "item"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestMoveWaitsForDurableProgress(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	old, err := a.Append(ctx, keyedAppend("hot", 0, "k", "created"), nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", map[string]*postgres.Store{"a": a, "b": b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.Pool(a).Exec(ctx, "INSERT INTO urdr_registry(kind,name,digest,data) VALUES('reactor','ledger','v1','')"); err != nil {
		t.Fatal(err)
	}
	m := postgres.Move{Key: "hot", From: "a", To: "b"}
	if err := p.Move(ctx, m); !errors.Is(err, store.ErrBehind) {
		t.Fatalf("move with lag: %v", err)
	}
	if _, err := a.Append(ctx, keyedAppend("hot", 1, "more", "item"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := postgres.Pool(a).Exec(ctx, "INSERT INTO urdr_followers(name,shard,seq) VALUES('ledger',$1,$2)", old[0].Shard, old[0].Seq+1); err != nil {
		t.Fatal(err)
	}
	if err := p.Move(ctx, m); err != nil {
		t.Fatal(err)
	}
}

func TestPartitionBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	wrong := postgres.New(a.Pool(), postgres.WithShards(a.Shards()+1))
	if _, err := postgres.OpenPartitions(ctx, dir, "invalid", "cart", map[string]*postgres.Store{"a": wrong}); err == nil {
		t.Error("accepted mismatched database shard count")
	}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"one", "two"} {
		if _, err := p.ResolveRoute(ctx, "carts", key, "a"); err != nil {
			t.Fatal(err)
		}
	}
	cmd := keyedAppend("one", 0, "", "first")
	cmd.Outcome = nil
	cmd.Writes = append(cmd.Writes, keyedAppend("two", 0, "", "second").Writes...)
	if _, err := a.Append(ctx, cmd, nil); err == nil {
		t.Error("accepted a two-stream append")
	}
}

func TestOpenPartitionsFencesReadsAndNoEventWrites(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cells := map[string]*postgres.Store{"a": a, "b": b}
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResolveRoute(ctx, "carts", "hot", "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, keyedAppend("hot", 0, "k1", "added"), nil); err != nil {
		t.Fatal(err)
	}
	if err := p.Move(ctx, postgres.Move{Key: "hot", From: "a", To: "b"}); err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "cart", ID: "hot"}
	if _, err := store.Collect(a.Load(ctx, ref, store.Range{})); !errors.Is(err, postgres.ErrMoving) {
		t.Errorf("Load on retired OpenPartitions cell = %v, want ErrMoving", err)
	}
	if _, _, _, err := a.LoadFromSnapshot(ctx, ref, "v1", 0); !errors.Is(err, postgres.ErrMoving) {
		t.Errorf("LoadFromSnapshot on retired OpenPartitions cell = %v, want ErrMoving", err)
	}
	if _, _, err := a.LoadSnapshot(ctx, ref, "v1", 0); !errors.Is(err, postgres.ErrMoving) {
		t.Errorf("LoadSnapshot on retired OpenPartitions cell = %v, want ErrMoving", err)
	}
	if _, _, err := a.OutcomeFor(ctx, ref, "k1", 0); !errors.Is(err, postgres.ErrMoving) {
		t.Errorf("OutcomeFor on retired OpenPartitions cell = %v, want ErrMoving", err)
	}
	// Unkeyed zero-event Append with snapshot and inline write must be fenced on retired cell a.
	noEvents := store.Append{
		Writes: []store.Write{{Stream: ref, Expected: 1}},
		Snapshots: []store.SnapshotWrite{{
			Stream: ref, StateVersion: "v1", Snapshot: store.Snapshot{Version: 1, Data: []byte("{}")},
		}},
	}
	if _, err := a.Append(ctx, noEvents, func(ctx context.Context, tx store.Writer, _ []store.Record) error {
		return postgres.ExecForTest(ctx, tx, "SELECT 1")
	}); err == nil {
		t.Error("unkeyed zero-event Append committed on retired OpenPartitions cell")
	}
}
