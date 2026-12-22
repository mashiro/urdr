package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestOpenInvalidShardsReleasesConnection(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	count := func() int {
		var n int
		if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := count()
	for range 3 {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected invalid shard count panic")
				}
			}()
			_, err := postgres.Driver{Options: []postgres.Option{postgres.WithShards(0)}}.Open(t.Context(), pool.Config().ConnString())
			if err != nil {
				t.Fatal(err)
			}
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		after := count()
		if after == before {
			t.Logf("connections before %d after %d", before, after)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connections before %d after %d", before, after)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
