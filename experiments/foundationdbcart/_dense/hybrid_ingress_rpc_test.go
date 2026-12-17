//go:build densesystem && hybridpropose

package main

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestHybridIngress(t *testing.T) {
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	g, _ := pair(t, 4)
	rpc := &readCounts{gateway: g}
	gatewayServer := httptest.NewServer(vectorHandler(rpc))
	defer gatewayServer.Close()
	app := urdr.ConnectTrial(newVector(gatewayServer.URL, gatewayServer.Client()))
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	stream.SnapshotEvery(1, "local-cart-v1")
	cmd := load.NewLoadServiceAddItemCommand(stream, cart.add)
	client := hybridIngress(t, app, cmd)
	ctx := t.Context()
	if _, err := client.AddItem(ctx, item("x", "bad", "")); connect.CodeOf(err) != connect.CodeInvalidArgument || rpc.commits.Load() != 0 {
		t.Fatal(err, rpc.commits.Load())
	}
	out, err := client.AddItem(ctx, item("x", "one", "sku"))
	if err != nil || out.GetToken() == "" || out.GetVersion() != 1 || rpc.commits.Load() != 1 || rpc.lookups.Load() != 0 {
		t.Fatal(out, err)
	}
	again, err := client.AddItem(ctx, item("x", "one", "sku"))
	if err != nil || again.GetToken() != out.GetToken() || again.GetVersion() != 1 {
		t.Fatal(again, err)
	}
	if _, err := client.AddItem(ctx, item("x", "one", "changed")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	last, err := client.AddItem(ctx, item("x", "two", "sku"))
	if err != nil || last.GetToken() == out.GetToken() || last.GetVersion() != 2 {
		t.Fatal(last, err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}
