package main

import (
	"crypto/subtle"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

const nativeToken = "Bearer offline-test"

func privateHandler(srv *connect.Server, g urdrv1connect.ClusterServiceHandler, read reader, options ...connecthttp.Option) http.Handler {
	urdrv1connect.RegisterClusterServiceHandler(srv, g)
	registerCombined(srv, read)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv, append(options, connecthttp.WithCompressMinBytes(1024))...)
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(nativeToken)) != 1 {
			rw.WriteHeader(401)
			return
		}
		mux.ServeHTTP(rw, r)
	})
}
