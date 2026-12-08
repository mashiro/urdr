package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// aheadSQL and aheadReactorSQL must use an Index Only Scan on
// urdr_events_order rather than a Seq Scan on urdr_events, both before
// and after ANALYZE and under a generic plan.
func TestAheadUsesIndexOnlyScan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := postgrestest.Pool(t)
	s := New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO urdr_events (tx_id, stream_type, stream_id, version, event, data)
		SELECT (1000 + g)::text::xid8, 'cart', 'c' || (g / 10), (g % 10) + 1, 'item_added', '\x01'::bytea
		FROM generate_series(1, 5000) AS g`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO urdr_projections (name, tx_id, position) VALUES ('caught_up', '6000'::xid8, 5000)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE urdr_events, urdr_projections, urdr_paused`); err != nil {
		t.Fatal(err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET plan_cache_mode = force_generic_plan`); err != nil {
		t.Fatal(err)
	}

	checkPlan := func(name, sql string, args ...any) {
		t.Helper()
		rows, err := conn.Query(ctx, "EXPLAIN "+sql, args...)
		if err != nil {
			t.Fatalf("%s: EXPLAIN: %v", name, err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatalf("%s: scan: %v", name, err)
			}
			lines = append(lines, line)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: rows: %v", name, err)
		}
		plan := strings.Join(lines, "\n")
		if strings.Contains(plan, "Seq Scan on urdr_events") {
			t.Errorf("%s used Seq Scan on urdr_events:\n%s", name, plan)
		}
		if !strings.Contains(plan, "Index Only Scan using urdr_events_order") {
			t.Errorf("%s did not use Index Only Scan on urdr_events_order:\n%s", name, plan)
		}
	}

	checkPlan("ahead", aheadSQL, "caught_up")
	checkPlan("aheadReactor", aheadReactorSQL, "caught_up", "reactor")
}
