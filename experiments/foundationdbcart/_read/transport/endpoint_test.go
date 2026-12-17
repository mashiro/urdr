package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPassiveSwitch(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer b.Close()
	p := newEndpoint(a.URL, b.URL)
	for i, want := range []int{503, 503, 502, 204} {
		if i == 2 {
			a.Close()
		}
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("POST", "/same", nil))
		if w.Code != want {
			t.Fatalf("step %d: %d", i, w.Code)
		}
	}
}
