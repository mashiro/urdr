//go:build densesystem && hybridpropose

package main

import (
	"fmt"
	"net/http"
	"os"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/internal/loadcart"
)

func TestHybridJoined(t *testing.T) {
	t.Setenv("FDB_DECISION_INDEX", os.Getenv("HYBRID_DECISION_INDEX"))
	t.Setenv("FDB_SHORT_KEYS", os.Getenv("HYBRID_SHORT_KEYS"))
	t.Setenv("FDB_COMMAND_FIRST", os.Getenv("HYBRID_COMMAND_FIRST"))
	t.Setenv("FDB_SMALL_HEAD", os.Getenv("HYBRID_SMALL_HEAD"))
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("HYBRID_PACKET", "1")
	g, _ := pair(t, 4)
	one := startAppChild(t, g)
	two := startAppChild(t, g)
	a, b := ingressClient(t, one.url), ingressClient(t, two.url)
	ctx := t.Context()
	if _, err := a.AddItem(ctx, item("x", "bad", "")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	first, err := a.AddItem(ctx, item("x", "first", "sku"))
	if err != nil || first.GetVersion() != 1 || first.GetToken() == "" {
		t.Fatal(first, err)
	}
	if got := one.finish(t); got != [3]int64{0, 0, 1} {
		t.Fatal(got)
	}
	next, err := b.AddItem(ctx, item("x", "next", "sku"))
	if err != nil || next.GetVersion() != 2 || next.GetToken() == first.GetToken() {
		t.Fatal(next, err)
	}
	again, err := b.AddItem(ctx, item("x", "first", "sku"))
	if err != nil || again.GetVersion() != 1 || again.GetToken() != first.GetToken() {
		t.Fatal(again, err)
	}
	if got := two.finish(t); got[2] < 2 || got[0] == 0 {
		t.Fatal(got)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}

// TestHybridAppChild exposes the same validated unary endpoint and
// dispatches packets directly to this process's typed storage service.
func TestHybridAppChild(t *testing.T) {
	serveHybridChild(t, func(rpc *readCounts) http.Handler {
		if idx := rpc.gateway.index; idx != nil {
			if mode := os.Getenv("HYBRID_PRESSURE"); mode != "" {
				if mode == "cold" || mode == "parallel" {
					idx.limit = 1 << 14
				} else if mode != "full-summary" && mode != "preprobe" {
					idx.limit = 1 << 17
				}
				if mode == "parallel" || mode == "preprobe" {
					idx.parallel = true
					t.Cleanup(func() { fmt.Println("EARLY", idx.early.Load()) })
				}
				idx.recent = mode == "recent"
				idx.summarize = mode == "summary" || mode == "full-summary" || mode == "preprobe"
				t.Cleanup(func() {
					idx.mu.Lock()
					defer idx.mu.Unlock()
					fmt.Println("PRESSURE", mode, idx.limit, idx.size, len(idx.streams))
				})
			}
			if os.Getenv("HYBRID_HINT") == "1" {
				rpc.gateway.hint = new(readHint)
				if os.Getenv("HYBRID_HEAD_CACHE") == "1" {
					rpc.gateway.hint.heads = &headCache{mixed: os.Getenv("HYBRID_MIXED_HEAD") == "1"}
					if rpc.gateway.hint.heads.mixed {
						t.Cleanup(func() { fmt.Println("MIXED_HEAD", true) })
					}
					t.Cleanup(func() { fmt.Println("CACHED_HEAD", rpc.gateway.hint.heads.hits.Load()) })
				}
				t.Cleanup(func() { fmt.Println("HINT", rpc.gateway.hint.used.Load()) })
			}
			t.Cleanup(func() { fmt.Println("SKIPPED", idx.skipped.Load()) })
		}
		vector := packetClient(rpc, vectorServer{rpc})
		if os.Getenv("HYBRID_STRIPES") == "1" && rpc.gateway.hint != nil {
			vector.heads = rpc.gateway.hint.heads
			t.Cleanup(func() { fmt.Println("STRIPES", len(vector.pending)) })
		}
		t.Cleanup(func() { fmt.Println("LOCALPACKET", vector.calls.Load()) })
		app := urdr.ConnectTrial(vector)
		if os.Getenv("HYBRID_LINES") == "1" {
			stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			if os.Getenv("HYBRID_BINARY") == "1" {
				stream.SnapshotEvery(1, "load-cart-binary-v1")
				stream.SnapshotWith(encodeCart, decodeCart)
			} else {
				stream.SnapshotEvery(1, "load-cart-v1")
			}
			cmd := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
			return app.Handler(loadv1connect.ServeLoadService(lineService{cmd: cmd}))
		}
		stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
		stream.SnapshotEvery(1, "local-cart-v1")
		cmd := load.NewLoadServiceAddItemCommand(stream, cart.add)
		return app.Handler(loadv1connect.ServeLoadService(ingressService{cmd: cmd}))
	})
}
