package main

import (
	"context"
	"testing"
	"time"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestLoadCluster(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := func() string { return postgrestest.Pool(t).Config().ConnString() }
	directory := db()
	members := []string{db(), db()}
	for range 2 {
		cluster, closeAll, err := openLoadCluster(ctx, directory, members)
		if err != nil {
			t.Fatal(err)
		}
		defer closeAll()
		if err := cluster.WaitRebalanced(ctx); err != nil {
			t.Fatal(err)
		}
		if sources, _ := cluster.Sources(); len(sources) != len(members) {
			t.Fatalf("got %d event stores", len(sources))
		}
	}
}
