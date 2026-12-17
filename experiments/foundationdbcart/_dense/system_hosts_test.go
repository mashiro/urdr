//go:build densesystem

package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
)

// systemDB keeps credentials on the subscriber and audit machines.
func systemDB(t *testing.T) *pgxpool.Pool {
	if os.Getenv("SYSTEM_SQL") != "postgres" {
		return reports(t)
	}
	if os.Getenv("PGHOST") == "" {
		t.Fatal("missing projection host")
	}
	cfg, e := pgxpool.ParseConfig("")
	if e != nil {
		t.Fatal(e)
	}
	if capacityTelemetryEnabled() {
		cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	}
	db, e := pgxpool.NewWithConfig(t.Context(), cfg)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(db.Close)
	var durable bool
	if e = db.QueryRow(t.Context(), "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on' AND current_setting('server_version_num')::int / 10000 = 19").Scan(&durable); e != nil || !durable {
		t.Fatal("expected durable PostgreSQL 19", e)
	}
	return db
}

// TestSystemHosts runs a single generated role on a preconfigured private host.
// The external driver cannot start, stop or reconfigure an FDB server.
func TestSystemHosts(t *testing.T) {
	role := os.Getenv("ROLE")
	if role == "" {
		t.Skip()
	}
	switch role {
	case "schema":
		systemSchema(t)
	case "proxy":
		if err := serveCapacity(os.Getenv("ADDR"), sysProxy(strings.Split(os.Getenv("SYSTEM_PEERS"), ",")), nil); err != nil {
			t.Fatal(err)
		}
	case "driver", "owners", "sustain":
		g, err := open("shop", "cart", "shop-1", 64)
		if err != nil {
			t.Fatal(err)
		}
		if role == "owners" {
			systemOwners(t, g)
			return
		}
		// Reusing a previous driver ID would measure saved command replay.
		existing, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			rows := tx.GetRange(tuple.Tuple{"dense", g.domain, g.source}, fdb.RangeOptions{Limit: 1}).GetSliceOrPanic()
			return len(rows), nil
		})
		if err != nil || existing != 0 {
			t.Fatal("expected fresh dense domain", existing, err)
		}
		db := systemDB(t)
		var fresh bool
		if err := db.QueryRow(t.Context(), "SELECT NOT EXISTS(SELECT FROM receipts) AND NOT EXISTS(SELECT FROM totals)").Scan(&fresh); err != nil || !fresh {
			t.Fatal("expected empty projection", err)
		}
		p, _ := sysPlan("base")
		apps := strings.Split(os.Getenv("SYSTEM_PEERS"), ",")
		if len(apps) > 2 || apps[0] == "" {
			t.Fatal("missing or unexpected writers")
		}
		if role == "sustain" {
			sustainedRun(t, g, db, apps)
			return
		}
		systemDrive(t, "hosts", p, g, os.Getenv("SYSTEM_URL"), apps, nil, nil)
	default:
		t.Fatal("unknown host role", role)
	}
}

// systemOwners pairs each existing history value with its storage addresses.
func systemOwners(t *testing.T, g *gateway) {
	snapshot, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if e := tx.Options().SetIncludePortInAddress(); e != nil {
			return nil, e
		}
		result := map[string]any{}
		for i := range 48 {
			id := fmt.Sprintf("cart%06d", i)
			key := g.key("history", id, 1)
			value := tx.Get(key).MustGet()
			if len(value) == 0 {
				return nil, fmt.Errorf("missing history %s", id)
			}
			owners := tx.LocalityGetAddressesForKey(key).MustGet()
			result[id] = []any{fmt.Sprintf("%x", sha256.Sum256(value)), owners}
		}
		return result, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("OWNERS", string(data))
}
