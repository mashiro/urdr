//go:build fdb

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store/foundationdb"
)

const projectionName = "system"

func client(t *testing.T) urdr.ClusterClient {
	t.Helper()
	c, err := foundationdb.Open(clusterFile, "shop", "shop-1", shards, "cart")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func systemDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	var durable bool
	if err = db.QueryRow(t.Context(), "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on' AND current_setting('server_version_num')::int / 10000 = 19").Scan(&durable); err != nil || !durable {
		t.Fatal("expected durable PostgreSQL 19", err)
	}
	return db
}

func schema(t *testing.T, db *pgxpool.Pool) {
	if _, err := db.Exec(t.Context(), "CREATE TABLE receipts(position text PRIMARY KEY,cart text UNIQUE NOT NULL,units int NOT NULL)"); err != nil {
		t.Fatal(err)
	}
}

func TestSystemHosts(t *testing.T) {
	if os.Getenv("ROLE") != "schema" {
		t.Skip()
	}
	schema(t, systemDB(t))
}

type deliveries = []urdr.Delivery[*load.CartEvent]

func project(ctx context.Context, db *pgxpool.Pool, b deliveries) error {
	ids := make([]string, len(b))
	tokens := make([]string, len(b))
	for i, d := range b {
		item := d.Event.GetItemAdded()
		if d.Version != 1 || item.GetSku() != "sku" || item.GetQuantity() != 2 || capacityIndex(d.ID) < 0 || d.Position == "" {
			return errors.New("invalid cart event")
		}
		ids[i], tokens[i] = d.ID, d.Position
	}
	tag, err := db.Exec(ctx, `INSERT INTO receipts AS r(cart,position,units)
 SELECT id,token,2 FROM unnest($1::text[],$2::text[]) AS b(id,token)
 ON CONFLICT(position) DO UPDATE SET units=excluded.units
 WHERE r.cart=excluded.cart AND r.units=excluded.units`, ids, tokens)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(b)) {
		return errors.New("conflicting receipt")
	}
	return nil
}

func observer(c urdr.ClusterClient, db *pgxpool.Pool) (*urdr.App, *urdr.Reactor) {
	app := urdr.ConnectClient(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	reactor := urdr.NewReactor(app, projectionName, urdr.WithWorkers(4))
	urdr.ObserveBatch(reactor, stream, func(ctx context.Context, b deliveries) error {
		err := project(ctx, db, b)
		if err != nil {
			fmt.Println("projection error", err)
		}
		return err
	})
	return app, reactor
}

func TestSystemRole(t *testing.T) {
	var h http.Handler
	var run func(context.Context)
	switch os.Getenv("ROLE") {
	case "writer":
		var err error
		h, err = router(os.Getenv("SYSTEM_URL"))
		if err != nil {
			t.Fatal(err)
		}
	case "subscriber":
		app, _ := observer(client(t), systemDB(t))
		run = func(ctx context.Context) { app.Run(ctx) }
		mux := http.NewServeMux()
		health(mux)
		h = mux
	default:
		t.Skip()
	}
	if err := serveCapacity(os.Getenv("ADDR"), h, run); err != nil {
		t.Fatal(err)
	}
}
