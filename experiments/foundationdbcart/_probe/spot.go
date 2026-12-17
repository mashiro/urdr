// Copied only into disposable Spot builds of both revisions.
package main

import (
	"encoding/json"
	"net/http"
	"path"
	"sync"
	"time"
)

type operation struct {
	Calls, Nanoseconds int64
}

func monitored(next http.Handler) http.Handler {
	var mu sync.Mutex
	stats := make(map[string]operation)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/bench" {
			mu.Lock()
			defer mu.Unlock()
			_ = json.NewEncoder(w).Encode(stats)
			return
		}
		name := path.Base(r.URL.Path)
		start := time.Now()
		next.ServeHTTP(w, r)
		elapsed := time.Since(start).Nanoseconds()
		mu.Lock()
		defer mu.Unlock()
		op := stats[name]
		op.Calls++
		op.Nanoseconds += elapsed
		stats[name] = op
	})
}
