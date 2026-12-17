//go:build densesystem && firstwrite

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func directCart(g *gateway) *urdr.Command[cart, *load.AddItemRequest] {
	app := urdr.ConnectTrial(g)
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	return load.NewLoadServiceAddItemCommand(stream, cart.add)
}

func TestStampedDirectReplay(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 64)
	write := func(g *gateway) string {
		cmd := directCart(g)
		ctx := context.WithValue(t.Context(), optin.Add{}, cmd)
		out, e := cmd.Execute(ctx, item("cart", "once", "sku"))
		if e != nil || out.Version != 1 || out.State != 2 || out.Token == "" {
			t.Fatal(out, e)
		}
		return out.Token
	}
	if write(a) != write(b) {
		t.Fatal("replay changed token")
	}
	if e := b.auditLog(); e != nil {
		t.Fatal(e)
	}
}

// TestDirectWriter runs the generated command in the process with the FDB client.
func TestDirectWriter(t *testing.T) {
	if os.Getenv("ROLE") != "writer" {
		t.Skip()
	}
	g, e := open("shop", "cart", "shop-1", 64)
	if e != nil {
		t.Fatal(e)
	}
	cmd := directCart(g)
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	bindCartWriter(mux, func(string) *urdr.Command[cart, *load.AddItemRequest] { return cmd }, true)
	if e := serveCapacity(os.Getenv("ADDR"), mux, nil); e != nil {
		t.Fatal(e)
	}
}

func TestStampedWriterTiming(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_WRITE_SAMPLE", "2")
	a, _ := pair(t, 64)
	cmd := directCart(a)
	mux := http.NewServeMux()
	bindCartWriter(mux, func(string) *urdr.Command[cart, *load.AddItemRequest] { return cmd }, true)
	for _, sample := range []string{"", "1"} {
		req := httptest.NewRequest(http.MethodPost, "/add/cart"+sample, nil)
		req.Header.Set("X-Trial-Timing", sample)
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, req)
		if out.Code != 200 || out.Body.Len() == 0 {
			t.Fatal(out)
		}
		raw := out.Header().Get("X-Trial-Timing")
		if sample == "" {
			if raw != "" {
				t.Fatal(raw)
			}
			continue
		}
		var total, read, stage, commit, attempts, version int64
		if _, err := fmt.Sscan(raw, &total, &read, &stage, &commit, &attempts, &version); err != nil || version <= 0 || version > read || attempts != 1 || read <= 0 || commit <= 0 || total < read+stage+commit {
			t.Fatal(raw, err)
		}
	}
}
