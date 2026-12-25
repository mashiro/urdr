package postgres_test

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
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
	r, report := newPGStorage(t, pool).isolate(t)
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	if err := postgres.DropTestClaims(ctx, c, "sku"); !urdr.BeforeRestore(err) || connect.CodeOf(err) != connect.CodeFailedPrecondition || left() != 1 {
		t.Fatal("a former process dropped claims:", err, left())
	}
}

// betweenReads runs once between the two reads that tell a change about an
// owner.
type betweenReads struct{ run func() }

func (b *betweenReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, b, d.SQL)
}

func (b *betweenReads) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	sql, _ := ctx.Value(b).(string)
	if run := b.run; run != nil && (strings.Contains(sql, "FROM urdr_grants") || strings.Contains(sql, "FROM urdr_cell_state")) {
		b.run = nil
		run()
	}
}

// A registration that commits between the reads of the lanes and the contract
// has lost nothing. The owner is not there yet or is complete.
func TestChangeMeetsTheFirstRegistration(t *testing.T) {
	ctx := t.Context()
	between := &betweenReads{}
	pool := tracedPool(t, between)
	t.Cleanup(pool.Close)
	other, err := postgres.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	c, err := postgres.NewCell(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{ProcessingId: "ship", StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []string{"paid"}}.Build(),
	}}.Build()
	started := false
	between.run = func() {
		if _, err := other.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "ship", Contract: group}.Build()); err != nil {
			t.Error(err)
		}
		started = true
	}
	got, err := postgres.OwnerGroup(ctx, c, "ship")
	if err != nil || !started {
		t.Fatalf("a registration during the reads (%v) = %v, %v", started, got, err)
	}
	if got, err = postgres.OwnerGroup(ctx, c, "ship"); err != nil || got == nil {
		t.Fatalf("after the registration = %v, %v", got, err)
	}
}

// A worker can change a lane while an operation waits for the lock on it. The
// operation has to reach that lane too. One that stays closed gets no events
// from then on, without an error.
func TestAnOperationReachesALaneThatChanges(t *testing.T) {
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	c, err := postgres.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "mail"}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, hold := range []bool{true, false} {
		worker, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = worker.Rollback(context.Background()) }()
		var pid int
		if err := worker.QueryRow(ctx, `UPDATE urdr_grants SET issued_at=clock_timestamp() WHERE name='mail' AND shard=0 RETURNING pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- postgres.LimitLanes(ctx, c, "mail", hold) }()
		for waits := false; !waits; {
			if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&waits); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				t.Fatal("the operation did not wait for the lane:", err)
			default:
			}
		}
		if err := worker.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var missed int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_grants WHERE name='mail' AND (limit_seq IS NOT NULL)<>$1`, hold).Scan(&missed); err != nil {
			t.Fatal(err)
		}
		if missed != 0 {
			t.Errorf("hold=%v missed %d lanes", hold, missed)
		}
	}
}
