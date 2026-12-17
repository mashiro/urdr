//go:build densesystem && hybridpropose

package main

import (
	"context"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestHybridLocalGateway(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	a, b := pair(t, 4)
	rpc := &readCounts{gateway: a}
	stream := urdr.NewStream[cart, *load.CartEvent](urdr.ConnectTrial(rpc), "cart")
	stream.SnapshotEvery(1, "local-cart-v1")
	local := load.NewLoadServiceAddItemCommand(stream, cart.add)
	ctx := context.WithValue(t.Context(), optin.Add{}, local)
	srv := httptest.NewServer(handler(b))
	defer srv.Close()
	remote := proposalCommand(srv.URL)
	rpc.lose.Store(true)
	first, err := local.Execute(ctx, item("x", "one", "sku"))
	if err != nil || first.State != 2 || first.Version != 1 || first.Token == "" || rpc.commits.Load() != 1 || rpc.lookups.Load() != 1 {
		t.Fatal(first, err)
	}
	replay, err := remote.Execute(ctx, item("x", "one", "sku"))
	if err != nil || replay.Token != first.Token || replay.State != first.State {
		t.Fatal(replay, err)
	}
	second, err := remote.Execute(ctx, item("x", "two", "sku"))
	if err != nil || second.Version != 2 || second.State != 4 {
		t.Fatal(second, err)
	}
	last, err := local.Execute(ctx, item("x", "three", "sku"))
	if err != nil || last.Version != 3 || last.State != 6 || rpc.commits.Load() != 3 {
		t.Fatal(last, err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
}

func TestHybridBoundary(t *testing.T) {
	if os.Getenv("HYBRID_COMPARE") != "1" || os.Getenv("HYBRID_TRANSPORT") == "" {
		t.Skip()
	}
	for i, treatment := range []bool{false, true, true, false} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			var connect func(urdrv1connect.ClusterServiceClient) *urdr.App
			local := treatment && os.Getenv("HYBRID_TRANSPORT") == "local"
			if local || os.Getenv("HYBRID_VECTOR") == "1" {
				connect = urdr.ConnectTrial
			}
			t.Log("co-located", local)
			compareLayout(t, "1", i, connect)
		})
	}
}
