package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestClusterGuards(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cfg := postgres.ClusterConfig{Domain: "carts", StreamType: "cart", Buckets: 12}
	c, err := postgres.OpenCluster(ctx, dir, cfg, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if cell, err := postgres.JoinCell(ctx, dir, b, postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: "b", Endpoint: "https://b", Buckets: 12}); err == nil {
		cell.Close()
		t.Fatal("mixed API and database membership")
	}
	if err := c.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	for i, key := range bucketKeys {
		ref := store.StreamRef{Type: "cart", ID: key}
		_, db, err := c.Owner(ref)
		if err != nil {
			t.Fatal(err)
		}
		if (db == b) != (i < 6) {
			t.Fatalf("wrong owner for %q", key)
		}
		if _, err := store.Collect(db.Load(ctx, ref, store.Range{})); err != nil {
			t.Fatal(err)
		}
	}
	// No event and no command ID means neither trigger is reached. Even
	// this command must validate the guard before returning cached state.
	if _, err := a.Append(ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: bucketKeys[0]}}}}, nil); err == nil {
		t.Fatal("retired owner accepted an empty append")
	}
}
