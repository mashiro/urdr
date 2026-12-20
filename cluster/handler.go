// Package cluster exposes a storage client over Connect.
package cluster

import (
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// Handler serves the storage RPCs and readiness probe used by urdr.Connect.
func Handler(c urdr.ClusterClient) http.Handler {
	srv := connect.NewServer()
	urdrv1connect.RegisterClusterServiceHandler(srv, c)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := c.Check(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return mux
}
