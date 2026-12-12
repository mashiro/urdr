package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/routing"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestColdRemoteRouteDuringDirectoryOutage(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b, c := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	join := func(name string, s *postgres.Store) *postgres.Cell {
		cell, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cell.Close)
		return cell
	}
	ac := join("a", a)
	for _, k := range bucketKeys {
		if _, _, err := ac.ResolveEndpoint(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	bc := join("b", b)
	if err := bc.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	cc := join("c", c)
	if err := cc.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 3, 4)
	var slot int
	if err := dir.Pool().QueryRow(ctx, "SELECT partition_key::int FROM urdr_routes WHERE cell='b' LIMIT 1").Scan(&slot); err != nil {
		t.Fatal(err)
	}
	key := bucketKeys[slot]
	// This router has never looked up the key. Remove a third owner too.
	cc.Close()
	c.Close()
	dir.Close()
	exercise := func(from *postgres.Cell, version uint64) {
		t.Helper()
		r := routing.Discover(from, func(endpoint string) *postgres.Store {
			if endpoint != "https://b" {
				t.Fatalf("stale destination %q", endpoint)
			}
			return b
		})
		dst, err := r.Resolve(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		cmd := keyedAppend(key, version, fmt.Sprintf("new-%d", version), "updated")
		if _, err := dst.Append(ctx, cmd, nil); err != nil {
			t.Fatal(err)
		}
		records, err := store.Collect(dst.Load(ctx, cmd.Writes[0].Stream, store.Range{}))
		if err != nil || len(records) != int(version+1) {
			t.Fatal(len(records), err)
		}
		if _, err := a.Append(ctx, cmd, nil); err == nil {
			t.Fatal("old owner writable")
		}
		if _, err := store.Collect(a.Load(ctx, cmd.Writes[0].Stream, store.Range{})); !errors.Is(err, postgres.ErrMoving) {
			t.Fatalf("old owner read: %v", err)
		}
	}
	exercise(ac, 1)
	ac.Close()
	restarted := join("a", a)
	exercise(restarted, 2)
	if _, _, err := restarted.ResolveEndpoint(ctx, "new"); err != nil {
		t.Fatal(err)
	}
}

// Disconnect every directory session, including LISTEN. A previously enrolled
// cell must reopen from YAML, keep serving data and catch up after reconnect.
func TestCellDirectoryDisconnectAndRecovery(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	admin := postgrestest.Pool(t)
	directory := postgrestest.Pool(t)
	db := directory.Config().ConnConfig.Database
	open := func(name, dsn string) *postgres.Cell {
		cfg := fmt.Sprintf("directory: %q\ncell:\n  buckets: 12\n  database: %q\n  name: %s\n  endpoint: https://%s\n", directory.Config().ConnString(), dsn, name, name)
		c, err := postgres.OpenCell(ctx, "carts", "cart", strings.NewReader(cfg))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	aDSN := postgrestest.Pool(t).Config().ConnString()
	a := open("a", aDSN)
	for _, k := range []string{bucketKeys[0], bucketKeys[11]} {
		if _, _, err := a.ResolveEndpoint(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Store().Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	b := open("b", postgrestest.Pool(t).Config().ConnString())
	if err := b.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	// PostgreSQL is shared by other tests. Block only this test's disposable
	// directory database and keep both event databases available.
	alter := "ALTER DATABASE " + pgx.Identifier{db}.Sanitize() + " ALLOW_CONNECTIONS "
	if _, err := admin.Exec(ctx, alter+"false"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE datname=$1", db); err != nil {
		t.Fatal(err)
	}
	a.Close()
	a = open("a", aDSN)
	for _, route := range []struct {
		router, owner *postgres.Cell
		key, name     string
	}{{a, b, bucketKeys[0], "b"}, {b, a, bucketKeys[11], "a"}} {
		if got, _, err := route.router.ResolveEndpoint(ctx, route.key); err != nil || got != route.name {
			t.Fatalf("outage: %q %v", got, err)
		}
		cmd := keyedAppend(route.key, 1, "write-"+route.key, "updated")
		if _, err := route.owner.Store().Append(ctx, cmd, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := route.owner.Store().Append(ctx, cmd, nil); !errors.Is(err, store.ErrDuplicateCommand) {
			t.Fatalf("retry: %v", err)
		}
		_, _, history, err := route.owner.Store().LoadFromSnapshot(ctx, cmd.Writes[0].Stream, "v", 0)
		if err != nil || len(history) != 2 {
			t.Fatal(err, len(history))
		}
	}
	owner, _, err := a.ResolveEndpoint(ctx, "unknown")
	if err != nil {
		t.Fatal(err)
	}
	dst := map[string]*postgres.Cell{"a": a, "b": b}[owner]
	if _, err := dst.Store().Append(ctx, keyedAppend("unknown", 0, "fresh", "added"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, alter+"true"); err != nil {
		t.Fatal(err)
	}
	// Membership added during recovery must reach both existing routers.
	third := open("c", postgrestest.Pool(t).Config().ConnString())
	if err := third.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	for {
		got, _, err := a.ResolveEndpoint(ctx, bucketKeys[0])
		if err == nil && got == "c" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err(), err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// A live router with a delayed route update must not observe two serving
// owners. An expired heartbeat only affects acknowledgement waits.
func TestCellPublishesBeforeServing(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	join := func(name string, s *postgres.Store) *postgres.Cell {
		c, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Buckets: 12, Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	first := join("a", a)
	for _, k := range []string{bucketKeys[0], bucketKeys[11]} {
		if _, _, err := first.ResolveEndpoint(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "add"), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Delay a's receipt for the moved key while leaving its local fence live.
	if _, err := dir.Pool().Exec(ctx, `CREATE FUNCTION hold_address() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF OLD.recipient='a' AND OLD.partition_key='00000' THEN RETURN NULL; END IF; RETURN OLD; END $$;
 CREATE TRIGGER delay_address BEFORE DELETE ON urdr_route_queue FOR EACH ROW EXECUTE FUNCTION hold_address()`); err != nil {
		t.Fatal(err)
	}
	second := join("b", b)
	for {
		var owner, phase string
		if err := dir.Pool().QueryRow(ctx, "SELECT cell,phase FROM urdr_routes WHERE partition_key='00000'").Scan(&owner, &phase); err != nil {
			t.Fatal(err)
		}
		if owner == "b" {
			if phase != "activate" {
				t.Fatalf("owner already serving before distribution: %q", phase)
			}
			var queued bool
			if err := dir.Pool().QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_route_queue WHERE recipient='a' AND partition_key='00000')").Scan(&queued); err != nil || !queued {
				t.Fatal("missing route announcement", err)
			}
			break
		}
	}
	for _, s := range []*postgres.Store{a, b} {
		if _, err := s.Append(ctx, keyedAppend(bucketKeys[0], 1, "premature", "bad"), nil); err == nil {
			t.Fatal("accepted before handoff")
		}
	}
	if _, err := a.Append(ctx, keyedAppend(bucketKeys[11], 1, "unrelated", "ok"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Pool().Exec(ctx, "DROP TRIGGER delay_address ON urdr_route_queue"); err != nil {
		t.Fatal(err)
	}
	if err := second.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Pool().Exec(ctx, "UPDATE urdr_cells SET live_until=now()-interval '1 hour' WHERE cell='b'"); err != nil {
		t.Fatal(err)
	}
	if name, _, err := first.ResolveEndpoint(ctx, bucketKeys[0]); err != nil || name != "b" {
		t.Fatal(name, err)
	}
	if _, err := b.Append(ctx, keyedAppend(bucketKeys[0], 1, "after", "ok"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, keyedAppend(bucketKeys[0], 1, "after", "ok"), nil); err == nil {
		t.Fatal("expiry handed ownership back")
	}
}

func TestBucketOfflineCreation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	join := func(name string, s *postgres.Store) *postgres.Cell {
		c, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	first, second := join("a", a), join("b", b)
	if err := second.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := dir.Pool().QueryRow(ctx, "SELECT count(*) FROM urdr_routes").Scan(&count); err != nil || count != 1024 {
		t.Fatal("missing preassigned routes", count, err)
	}
	dir.Close()
	stores := map[string]*postgres.Store{"https://a": a, "https://b": b}
	client := func(endpoint string) *postgres.Store { return stores[endpoint] }
	routers := []*routing.Router[*postgres.Store]{routing.Discover(first, client), routing.Discover(second, client)}
	type result struct {
		owner *postgres.Store
		err   error
	}
	seen := map[*postgres.Store]bool{}
	for i := range 64 {
		key := fmt.Sprintf("new-%d", i)
		results := make(chan result, 2)
		for _, router := range routers {
			go func() {
				dst, err := router.Resolve(ctx, key)
				if err == nil && dst != nil {
					_, err = dst.Append(ctx, keyedAppend(key, 0, key, "created"), nil)
				}
				results <- result{dst, err}
			}()
		}
		x, y := <-results, <-results
		if x.err != nil {
			x, y = y, x
		}
		if x.owner == nil || x.owner != y.owner || x.err != nil || !errors.Is(y.err, store.ErrDuplicateCommand) {
			t.Fatal(key, x.err, y.err)
		}
		seen[x.owner] = true
		wrong := a
		if x.owner == a {
			wrong = b
		}
		if _, err := wrong.Append(ctx, keyedAppend(key, 0, key, "bad"), nil); err == nil {
			t.Fatal("two writers")
		}
	}
	if len(seen) != 2 {
		t.Fatal(seen)
	}
	for s, want := range map[*postgres.Store]int{a: count, b: count / 2} {
		var routes, guards int
		if err := s.Pool().QueryRow(ctx, "SELECT (SELECT count(*) FROM urdr_route_replica),(SELECT count(*) FROM urdr_partitions)").Scan(&routes, &guards); err != nil || routes != count || guards != want {
			t.Fatal(routes, guards, count, err)
		}
	}
}

// An interruption during initial sync can leave peers on disk with only
// the first batch of buckets. Do not report this database as ready offline.
func TestBucketIncompleteBootstrap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cfg := postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: "a", Endpoint: "https://a", Buckets: 12}
	c, err := postgres.JoinCell(ctx, dir, a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	dir.Close()
	if _, err := a.Pool().Exec(ctx, "DELETE FROM urdr_route_replica WHERE partition_key='00011'"); err != nil {
		t.Fatal(err)
	}
	if reopened, err := postgres.JoinCell(ctx, dir, a, cfg); err == nil {
		reopened.Close()
		t.Fatal("accepted incomplete map")
	}
}

func TestBucketRejectsOccupiedTarget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, b, empty := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cfg := postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: "a", Endpoint: "https://a", Buckets: 12}
	c, err := postgres.JoinCell(ctx, dir, a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := b.Append(ctx, keyedAppend("1", 0, "existing", "data"), nil); err != nil {
		t.Fatal(err)
	}
	cfg.Name, cfg.Endpoint = "b", "https://b"
	if other, err := postgres.JoinCell(ctx, dir, b, cfg); err == nil {
		other.Close()
		t.Fatal("adopted occupied target")
	}
	target, err := postgres.JoinCell(ctx, dir, empty, cfg)
	if err != nil {
		t.Fatal(err)
	}
	target.Close()
}
