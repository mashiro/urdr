//go:build densesystem

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSystemRoute(t *testing.T) {
	peer := func(code int) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }))
		t.Cleanup(s.Close)
		return s
	}
	a, b := peer(503), peer(204)
	p := sysProxy([]string{a.URL, b.URL})
	call := func(want int) {
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("POST", "/rpc", nil))
		if w.Code != want {
			t.Fatalf("got %d want %d", w.Code, want)
		}
	}
	call(503)
	call(204)
	a.Close()
	call(502)
	call(204)
	call(204)
	b.Close()
	call(502)
	call(502)
}
