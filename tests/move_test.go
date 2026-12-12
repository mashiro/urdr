package urdr_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestMovedCommandKeepsItsOriginalPosition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a, b := newFixture(t), newFixture(t)
	a.migrate(t)
	b.migrate(t)
	req := withID(depositReq("hot", 7), "before")
	first, err := a.deposit.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	cells := map[string]*postgres.Store{"a": postgres.New(a.db), "b": postgres.New(b.db)}
	p, err := postgres.OpenPartitions(ctx, postgrestest.Open(t), "accounts", "account", cells)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Move(ctx, postgres.Move{Key: "hot", From: "a", To: "b"}); err != nil {
		t.Fatal(err)
	}
	again, err := b.deposit.Execute(ctx, req)
	if err != nil || again.Token != first.Token {
		t.Fatalf("replay %v, want %s: %v", again, first.Token, err)
	}
	if _, err := a.deposit.Execute(ctx, depositReq("hot", 100)); err == nil {
		t.Fatal("stale owner accepted a command")
	}
	if _, err := b.deposit.Execute(ctx, depositReq("hot", 5)); err != nil {
		t.Fatal(err)
	}
	state, version, err := b.accounts.StateAt(ctx, "hot", 0)
	if err != nil || version != 2 || state.Balance != 12 {
		t.Fatalf("state: %+v %d %v", state, version, err)
	}
	history, err := b.accounts.History(ctx, "hot", 0, 0)
	source, _ := cells["a"].Source(ctx)
	if err != nil || len(history.Events) != 2 || history.Events[0].Origin != source {
		t.Fatalf("original database lost: %+v %v", history, err)
	}
	var seen []string
	for _, stream := range []*urdr.Stream[Account, *testv1.AccountEvent]{a.accounts, b.accounts} {
		if err := stream.Replay(ctx, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
			seen = append(seen, d.Position)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 2 || seen[0] != first.Token {
		t.Fatalf("deliveries: %v", seen)
	}
	origin, _ := cells["b"].Source(ctx)
	if _, err := store.LocalPosition(origin, seen[1]); err != nil {
		t.Fatal(err)
	}
}
