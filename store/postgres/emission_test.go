package postgres_test

import (
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The claims that a change replaced can be the ones in use after a restore.
func TestDropClaimsOfFormerEpoch(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	claim := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, "INSERT INTO urdr_unique(namespace,value,stream_type,stream_id) VALUES('sku','tea','order','a')"); err != nil {
			t.Fatal(err)
		}
	}
	left := func() (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM urdr_unique").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	claim()
	if err := postgres.DropTestClaims(ctx, c, "sku"); err != nil || left() != 0 {
		t.Fatal(err, left())
	}
	claim()
	if _, err := pool.Exec(ctx, "UPDATE urdr_emission SET epoch='restored'"); err != nil {
		t.Fatal(err)
	}
	if err := postgres.DropTestClaims(ctx, c, "sku"); connect.CodeOf(err) != connect.CodeUnavailable || left() != 1 {
		t.Fatal("a former process dropped claims:", err, left())
	}
}
