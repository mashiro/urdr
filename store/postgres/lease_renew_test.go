package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// renewals counts the statements that renew leases.
type renewals struct{ n atomic.Int32 }

func (r *renewals) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "UPDATE urdr_leases") {
		r.n.Add(1)
	}
	return ctx
}

func (*renewals) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// The leases a process holds are renewed together, in one statement: what
// holding them costs does not grow with their number. One that was taken
// away is lost, and the others are kept.
func TestTheLeasesOfAProcessAreRenewedInOneStatement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	seen := &renewals{}
	cfg.ConnConfig.Tracer = seen
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	// Leases of 1.5 seconds are renewed every half second.
	const ttl = 1500 * time.Millisecond
	s := postgres.New(pool, postgres.WithLeaseTTL(ttl))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	const held = 8
	leases := make([]coord.Lease, held)
	for i := range leases {
		l, ok, err := s.AcquireLease(ctx, fmt.Sprintf("lease-%d", i))
		if err != nil || !ok {
			t.Fatalf("AcquireLease = %v, %v", ok, err)
		}
		leases[i] = l
		t.Cleanup(func() { _ = l.Release(context.WithoutCancel(ctx)) })
	}
	if err := leases[0].Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM urdr_leases WHERE name = 'lease-1'`); err != nil {
		t.Fatal(err)
	}
	select {
	case <-leases[1].Lost():
	case <-time.After(2 * ttl):
		t.Fatal("the lease taken away was not lost")
	}
	// Longer than the leases last: those kept were renewed.
	time.Sleep(ttl + ttl/2)
	for i, l := range leases[2:] {
		select {
		case <-l.Lost():
			t.Fatalf("lease-%d was lost", i+2)
		default:
		}
	}
	var live int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM urdr_leases WHERE expires_at > now()`).Scan(&live); err != nil || live != held-2 {
		t.Fatalf("live leases = %d, %v; want the %d kept", live, err, held-2)
	}
	// At most one statement each half second, with room for the time the
	// test took; one for each lease would be six each.
	if n, most := seen.n.Load(), int32(3*ttl/(500*time.Millisecond)+2); n == 0 || n > most {
		t.Fatalf("leases were renewed in %d statements, want at most %d: one for each time, not for each lease", n, most)
	}
}
