package postgres_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// polls keeps the statement the store's poll sends.
type polls struct {
	mu  sync.Mutex
	sql string
}

func (p *polls) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "array_agg(seq ORDER BY shard)") {
		p.mu.Lock()
		p.sql = d.SQL
		p.mu.Unlock()
	}
	return ctx
}
func (*polls) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// The store's poll runs ten times a second in every process: what it reads
// of the schedule is its first command through the index, however many
// commands are scheduled.
func TestThePollDoesNotReadTheWholeSchedule(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	seen := &polls{}
	cfg.ConnConfig.Tracer = seen
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO urdr_schedule (key, command, data, due_at, next_at)
		SELECT 'k' || g, 'c', '\x00', now() + (g || ' hours')::interval, now() + (g || ' hours')::interval FROM generate_series(1, 20000) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE urdr_schedule`); err != nil {
		t.Fatal(err)
	}
	listening, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Listen(listening, func(coord.Notice) {})
	}()
	var sql string
	for deadline := time.Now().Add(10 * time.Second); sql == "" && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		seen.mu.Lock()
		sql = seen.sql
		seen.mu.Unlock()
	}
	stop()
	<-done
	if sql == "" {
		t.Fatal("the store did not poll")
	}
	rows, err := pool.Query(ctx, "EXPLAIN (COSTS OFF) "+sql)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	text := strings.Join(plan, "\n")
	if strings.Contains(text, "Seq Scan on urdr_schedule") || !strings.Contains(text, "urdr_schedule_next") {
		t.Errorf("the poll reads the whole schedule:\n%s", text)
	}
	// What it tells of the reactors' positions, it reads in one pass.
	if n := strings.Count(text, "on urdr_followers"); n != 1 {
		t.Errorf("the poll reads urdr_followers %d times, want once:\n%s", n, text)
	}
}
