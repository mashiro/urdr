package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWriteSample(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Trial-Timing") != "1" || r.Method != "POST" {
			t.Error("missing sample")
		}
		w.Header().Set("X-Trial-Timing", "15 5 3 4 1 2")
	}))
	defer good.Close()
	var p writeSample
	res, err := p.post(good.Client(), good.URL, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if !p.valid() || p.Serve != 15 || p.Read != 5 || p.Stage != 3 || p.Commit != 4 || p.Attempts != 1 || p.Version != 2 {
		t.Fatal(p)
	}
	for _, raw := range []string{"", "15 5 3", "15 -1 3 4 1 0", "15 8 8 8 1 2", "15 1 2 3 0 0", "15 1 2 3 1 2"} {
		v := writeSample{Acquire: 1, Total: 100}
		v.parse(raw)
		if v.valid() {
			t.Fatal(raw, v)
		}
	}
}
