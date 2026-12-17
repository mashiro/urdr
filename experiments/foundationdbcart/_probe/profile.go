// Copied into a disposable instrumented build only.
package main

import (
	"encoding/json"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
	"sync"
	"time"
)

type observation struct {
	Calls, Nanoseconds, In, Out, Gzip int64
}

var totals struct {
	sync.Mutex
	values map[string]observation
}

func observe(name string, start time.Time, in, out int64, gzip bool) {
	elapsed := time.Since(start).Nanoseconds()
	totals.Lock()
	defer totals.Unlock()
	o := totals.values[name]
	o.Calls++
	o.Nanoseconds += elapsed
	o.In += in
	o.Out += out
	if gzip {
		o.Gzip++
	}
	totals.values[name] = o
}

type counter struct {
	http.ResponseWriter
	bytes int64
}

func (w *counter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func measured(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		c := &counter{ResponseWriter: w}
		next.ServeHTTP(c, r)
		observe(r.URL.Path, start, r.ContentLength, c.bytes, c.Header().Get("Content-Encoding") == "gzip")
	})
}

func init() {
	totals.values = make(map[string]observation)
	runtime.SetBlockProfileRate(1000000)
	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		totals.Lock()
		defer totals.Unlock()
		_ = json.NewEncoder(w).Encode([]any{os.Args[1], mem.TotalAlloc, mem.Mallocs, totals.values})
	})
	go func() { panic(http.ListenAndServe(":6060", nil)) }()
}
