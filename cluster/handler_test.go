package cluster_test

import (
	"context"
	"crypto/rand"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestServerCell(t *testing.T) {
	types := []string{"cart", "order"}
	cell, err := postgres.OpenCell(t.Context(), postgrestest.Pool(t).Config().ConnString(), types)
	if err != nil {
		t.Fatal(err)
	}
	testServerCell(t, cell, types)
}

func TestServerFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires URDR_TEST_FDB_CLUSTER_FILE")
	}
	types := []string{"cart", "order"}
	id := rand.Text()
	cell, err := foundationdb.Open(file, id, id, 4, types...)
	if err != nil {
		t.Fatal(err)
	}
	testServerCell(t, cell, types)
}

func testServerCell(t *testing.T, cell urdr.Cell, types []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	defer func() {
		if err := cell.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(cluster.Handler(cell))
	defer srv.Close()
	c, err := urdr.Connect(ctx, srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}()
	if !slices.Equal(c.StreamTypes(), types) {
		t.Fatal(c.StreamTypes())
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := srv.Config.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err == nil {
		t.Fatal("server still reachable after shutdown")
	}
	if err := cell.Check(ctx); err != nil {
		t.Fatalf("shutdown closed the caller's Cell: %v", err)
	}
}
