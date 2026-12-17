//go:build densesystem && hybridpropose

package main

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/internal/loadcart"
)

func TestHybridLines(t *testing.T) {
	for _, codec := range []string{"0", "1"} {
		t.Run(codec, func(t *testing.T) {
			t.Setenv("HYBRID_BINARY", codec)
			checkLineReplay(t)
		})
	}
}
func checkLineReplay(t *testing.T) {
	state := loadcart.State{Lines: map[string]int32{"sku-0": 4, "sku-1": 2, "sku-2": 2}, Items: 8}
	if !validLines(state, 4) {
		t.Fatal("correct snapshot rejected")
	}
	state.Lines["sku-1"] = 4
	state.Lines["sku-0"] = 2
	if validLines(state, 4) {
		t.Fatal("correct total hid wrong lines")
	}
	for _, name := range []string{"FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_HYBRID", "HYBRID_PACKET", "HYBRID_LINES"} {
		t.Setenv(name, "1")
	}
	g, _ := pair(t, 4)
	ctx := t.Context()
	one := startAppChild(t, g)
	c := ingressClient(t, one.url)
	first, err := c.AddItem(ctx, item("a", "first", "sku-0"))
	if err != nil || first.GetVersion() != 1 || first.GetToken() == "" {
		t.Fatal(first, err)
	}
	second, err := c.AddItem(ctx, item("a", "next", "sku-1"))
	if err != nil || second.GetVersion() != 2 {
		t.Fatal(second, err)
	}
	one.finish(t)
	two := startAppChild(t, g)
	c = ingressClient(t, two.url)
	for i, sku := range []string{"sku-2", "sku-0"} {
		out, err := c.AddItem(ctx, item("a", sku, sku))
		if err != nil || out.GetVersion() != uint64(3+i) {
			t.Fatal(out, err)
		}
	}
	replay, err := c.AddItem(ctx, item("a", "first", "sku-0"))
	if err != nil || replay.GetVersion() != 1 || replay.GetToken() != first.GetToken() {
		t.Fatal(replay, err)
	}
	if _, err := c.AddItem(ctx, item("a", "first", "sku-1")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	two.finish(t)
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}

type lineService struct {
	loadv1connect.UnimplementedLoadServiceHandler
	cmd *urdr.Command[loadcart.State, *load.AddItemRequest]
}

func (s lineService) AddItem(ctx context.Context, req *load.AddItemRequest) (*load.AddItemResponse, error) {
	out, err := s.cmd.Execute(context.WithValue(ctx, optin.Add{}, s.cmd), req)
	if err != nil {
		return nil, err
	}
	if !validLines(out.State, out.Version) {
		return nil, gap()
	}
	return load.AddItemResponse_builder{Version: out.Version, Token: out.Token}.Build(), nil
}

// validLines checks every SKU independently of the total. Each cart
// receives two units per call in a fixed three-SKU rotation.
func validLines(state loadcart.State, version uint64) bool {
	if version == 0 || uint64(state.Items) != 2*version || len(state.Lines) != min(int(version), 3) {
		return false
	}
	for index, sku := range lineSKUs {
		want := (version + 2 - uint64(index)) / 3
		if uint64(state.Lines[sku]) != want*2 {
			return false
		}
	}
	return true
}
