//go:build ownerfake

package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestOwnerDirectCommand(t *testing.T) {
	g, db := fixture()
	g.generation = 0
	var hits [2]atomic.Int32
	peer := func(i int) *httptest.Server {
		h := handler(g)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits[i].Add(1)
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	a, b := peer(0), peer(1)
	cmd := command(a.URL + "," + b.URL)
	add := func() string {
		out, err := cmd.Execute(t.Context(), item("cart", "once", "sku"))
		if err != nil || out.State != 2 || out.Version != 1 || out.Token == "" {
			t.Fatal(out, err)
		}
		return out.Token
	}
	token := add()
	if hits[0].Load() != 1 || hits[1].Load() != 1 {
		t.Fatal("expected one lookup and one commit across both gateways")
	}
	if add() != token || hits[0].Load() != 2 || hits[1].Load() != 2 {
		t.Fatal("replay changed position")
	}
	if n, e := number(db.data[string(g.key("counter", 0))]); e != nil || n != 1 {
		t.Fatal("duplicate append", n, e)
	}
}

// BenchmarkGatewayRoute isolates the HTTP hop with a fresh cart per request.
// Both servers share a single transaction double, so use sequential calls.
func BenchmarkGatewayRoute(b *testing.B) {
	for _, route := range []string{"proxy", "direct"} {
		b.Run(route, func(b *testing.B) {
			g, db := fixture()
			g.generation = 0
			a, c := httptest.NewServer(handler(g)), httptest.NewServer(handler(g))
			defer a.Close()
			defer c.Close()
			endpoint := a.URL + "," + c.URL
			if route == "proxy" {
				proxy := httptest.NewServer(sysProxy([]string{a.URL, c.URL}))
				defer proxy.Close()
				endpoint = proxy.URL
			}
			cmd := command(endpoint)
			b.ReportAllocs()
			for b.Loop() {
				clear(db.data)
				db.attempts = db.attempts[:0]
				out, err := cmd.Execute(b.Context(), item("cart", "once", "sku"))
				if err != nil || out.State != 2 || out.Version != 1 || out.Token == "" {
					b.Fatal(out, err)
				}
			}
		})
	}
}
