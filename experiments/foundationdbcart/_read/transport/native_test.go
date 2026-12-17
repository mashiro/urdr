package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

func TestPrivateMount(t *testing.T) {
	m := new(memory)
	h := privateHandler(connect.NewServer(), m, m.readBoth, connecthttp.WithReadMaxBytes(16))
	checkMount(t, h, 16)
}

func checkMount(t *testing.T, h http.Handler, limit int) {
	t.Helper()
	for _, path := range []string{urdrv1connect.ClusterServiceLookupDecisionProcedure, "/dense.private.v1.ReadService/ReadBoth"} {
		for _, auth := range []bool{false, true} {
			r := httptest.NewRequest("POST", path, bytes.NewReader(make([]byte, limit+1)))
			r.Header.Set("Content-Type", "application/proto")
			r.Header.Set("Connect-Protocol-Version", "1")
			want := http.StatusUnauthorized
			if auth {
				r.Header.Set("Authorization", nativeToken)
				want = http.StatusTooManyRequests
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != want {
				t.Fatal(path, w.Code, w.Body.String())
			}
		}
	}
}
