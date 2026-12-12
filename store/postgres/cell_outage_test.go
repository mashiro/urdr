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
		cell, err := postgres.JoinCell(ctx, dir, s, postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: name, Endpoint: "https://" + name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cell.Close)
		return cell
	}
	ac := join("a", a)
	for i := range 12 {
		k := fmt.Sprint(i)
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
	var key string
	if err := dir.Pool().QueryRow(ctx, "SELECT partition_key FROM urdr_routes WHERE cell='b' LIMIT 1").Scan(&key); err != nil {
		t.Fatal(err)
	}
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
	if _, _, err := restarted.ResolveEndpoint(ctx, "new"); err == nil {
		t.Fatal("created a new owner without the directory")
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
		cfg := fmt.Sprintf("directory: %q\ncell:\n  database: %q\n  name: %s\n  endpoint: https://%s\n", directory.Config().ConnString(), dsn, name, name)
		c, err := postgres.OpenCell(ctx, "carts", "cart", strings.NewReader(cfg))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	aDSN := postgrestest.Pool(t).Config().ConnString()
	a := open("a", aDSN)
	for _, k := range []string{"1", "2"} {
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
	}{{a, b, "1", "b"}, {b, a, "2", "a"}} {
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
	if _, _, err := a.ResolveEndpoint(ctx, "unknown"); err == nil {
		t.Fatal("assigned a new key during outage")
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
		got, _, err := a.ResolveEndpoint(ctx, "after")
		if err == nil && got != "" {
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
// owners. An expired heartbeat excludes a member from new placements only.
func TestCellPublishesBeforeServing(t *testing.T) {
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
	first := join("a", a)
	for _, k := range []string{"1", "2"} {
		if _, _, err := first.ResolveEndpoint(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "add"), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Delay a's receipt for the moved key while leaving its local fence live.
	if _, err := dir.Pool().Exec(ctx, `CREATE FUNCTION hold_address() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF OLD.recipient='a' AND OLD.partition_key='1' THEN RETURN NULL; END IF; RETURN OLD; END $$;
 CREATE TRIGGER delay_address BEFORE DELETE ON urdr_route_queue FOR EACH ROW EXECUTE FUNCTION hold_address()`); err != nil {
		t.Fatal(err)
	}
	second := join("b", b)
	for {
		var owner, phase string
		if err := dir.Pool().QueryRow(ctx, "SELECT cell,phase FROM urdr_routes WHERE partition_key='1'").Scan(&owner, &phase); err != nil {
			t.Fatal(err)
		}
		if owner == "b" {
			if phase != "activate" {
				t.Fatalf("owner already serving before distribution: %q", phase)
			}
			var queued bool
			if err := dir.Pool().QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_route_queue WHERE recipient='a' AND partition_key='1')").Scan(&queued); err != nil || !queued {
				t.Fatal("missing route announcement", err)
			}
			break
		}
	}
	for _, s := range []*postgres.Store{a, b} {
		if _, err := s.Append(ctx, keyedAppend("1", 1, "premature", "bad"), nil); err == nil {
			t.Fatal("accepted before handoff")
		}
	}
	if _, err := a.Append(ctx, keyedAppend("2", 1, "unrelated", "ok"), nil); err != nil {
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
	if name, _, err := first.ResolveEndpoint(ctx, "1"); err != nil || name != "b" {
		t.Fatal(name, err)
	}
	if _, err := b.Append(ctx, keyedAppend("1", 1, "after", "ok"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, keyedAppend("1", 1, "after", "ok"), nil); err == nil {
		t.Fatal("expiry handed ownership back")
	}
}
