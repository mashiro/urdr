package postgres_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// The clock of a lease is that of the database, so the test moves the times
// of the grant instead.
func TestExpiredGrants(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckExpiredGrants(t, c, func(d time.Duration) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE urdr_grants SET issued_at=issued_at-$1::interval,expires_at=expires_at-$1::interval`, d); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOverdueForALaterRelease(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckOverdueForLater(t, c, func(d time.Duration) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE urdr_grants SET retry_at=retry_at-$1::interval,blocked_until=blocked_until-$1::interval`, d); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), `UPDATE urdr_waits SET at=at-$1::interval WHERE at<'3000-01-01'`, d); err != nil {
			t.Fatal(err)
		}
		// The entries of the failures have their time, too.
		if _, err := pool.Exec(t.Context(), `UPDATE urdr_cell_state SET value=convert_to(jsonb_set(f,'{RetryAt}',to_jsonb((f->>'RetryAt')::timestamptz-$1::interval))::text,'UTF8')
 FROM (SELECT shard AS s,key AS k,convert_from(value,'UTF8')::jsonb AS f FROM urdr_cell_state WHERE key LIKE 'failing/%') e WHERE shard=s AND key=k`, d); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAParkedStreamDoesNotReadTheOthers(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), pool, postgres.WithShards(1))
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckParkedApart(t, c, func(key string) {
		t.Helper()
		tag, err := pool.Exec(t.Context(), `UPDATE urdr_cell_state SET value='{' WHERE key=$1`, key)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal(tag, err)
		}
	})
}
