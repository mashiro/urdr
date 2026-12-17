package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"google.golang.org/protobuf/proto"
)

type historyStub struct {
	urdrv1connect.ClusterServiceHandler
	size int
}

func (s historyStub) ReadHistory(context.Context, *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	event := v.DecidedEvent_builder{Data: make([]byte, s.size)}.Build()
	record := v.ClusterRecord_builder{Version: 1, StreamId: "test", Event: event}.Build()
	return v.ReadHistoryResponse_builder{ThroughVersion: 1, Records: []*v.ClusterRecord{record}}.Build(), nil
}

func TestGatewayCompression(t *testing.T) {
	payload, err := proto.Marshal(v.ReadHistoryRequest_builder{StreamId: "test"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		size     int
		encoding string
	}{{32, ""}, {4096, "gzip"}} {
		mux := gatewayMux(historyStub{size: tc.size})
		req := httptest.NewRequest(http.MethodPost, "/urdr.v1.ClusterService/ReadHistory", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/proto")
		req.Header.Set("Connect-Protocol-Version", "1")
		req.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != tc.encoding {
			t.Errorf("%d byte event: status %d, encoding %q, want 200 and %q", tc.size, rec.Code, rec.Header().Get("Content-Encoding"), tc.encoding)
		}
	}
}
