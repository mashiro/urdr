//go:build densesystem || ownerfake

package main

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
)

// sysProxy rotates once per RPC and quarantines a failed transport.
// The original caller decides whether a failed operation can be retried.
func sysProxy(peers []string) http.Handler {
	var next atomic.Uint64
	dead := make([]atomic.Bool, len(peers))
	pool := make([]*httputil.ReverseProxy, len(peers))
	for i, addr := range peers {
		target, err := url.Parse(addr)
		if err != nil {
			panic(err)
		}
		p := httputil.NewSingleHostReverseProxy(target)
		p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				dead[i].Store(true)
			}
			http.Error(w, err.Error(), http.StatusBadGateway)
		}
		pool[i] = p
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := int(next.Add(1) - 1)
		for j := range pool {
			i := (start + j) % len(pool)
			if !dead[i].Load() {
				pool[i].ServeHTTP(w, r)
				return
			}
		}
		http.Error(w, "no gateway", http.StatusBadGateway)
	})
}
