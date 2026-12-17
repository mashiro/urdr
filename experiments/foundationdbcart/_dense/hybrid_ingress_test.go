//go:build densesystem

package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
)

type ingressService struct {
	loadv1connect.UnimplementedLoadServiceHandler
	cmd *urdr.Command[cart, *load.AddItemRequest]
}

func (s ingressService) AddItem(ctx context.Context, req *load.AddItemRequest) (*load.AddItemResponse, error) {
	out, err := s.cmd.Execute(context.WithValue(ctx, optin.Add{}, s.cmd), req)
	if err != nil {
		return nil, err
	}
	// Each accepted test command adds two items. The public reply only
	// carries version and position, so check the state before serialization.
	if out.State != cart(2*out.Version) {
		return nil, gap()
	}
	return load.AddItemResponse_builder{Version: out.Version, Token: out.Token}.Build(), nil
}

func hybridIngress(t *testing.T, app *urdr.App, cmd *urdr.Command[cart, *load.AddItemRequest]) loadv1connect.LoadServiceClient {
	t.Helper()
	srv := httptest.NewServer(app.Handler(loadv1connect.ServeLoadService(ingressService{cmd: cmd})))
	t.Cleanup(srv.Close)
	return ingressClient(t, srv.URL)
}

func ingressClient(t *testing.T, url string) loadv1connect.LoadServiceClient {
	t.Helper()
	pool := http.DefaultTransport.(*http.Transport).Clone()
	pool.MaxIdleConnsPerHost = 256
	pool.MaxIdleConns = 256
	t.Cleanup(pool.CloseIdleConnections)
	return loadv1connect.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: pool}, url)))
}

func opaqueKey(id, version int) string {
	var seed [16]byte
	binary.BigEndian.PutUint64(seed[:8], uint64(id))
	binary.BigEndian.PutUint64(seed[8:], uint64(version))
	h := sha256.Sum256(seed[:])
	return hex.EncodeToString(h[:16])
}

var lineSKUs = [...]string{"sku-0", "sku-1", "sku-2"}

func ingressWriter(ctx context.Context, client loadv1connect.LoadServiceClient) func(int, int) (string, error) {
	rotate := os.Getenv("HYBRID_ROTATE") == "1"
	opaque := os.Getenv("HYBRID_OPAQUE") == "1"
	return func(id, version int) (string, error) {
		var key string
		if opaque {
			key = opaqueKey(id, version)
		} else {
			key = strconv.Itoa(version)
		}
		sku := "sku"
		if rotate {
			sku = lineSKUs[version%len(lineSKUs)]
		}
		out, err := client.AddItem(ctx, item(strconv.Itoa(id), key, sku))
		if err != nil {
			return "", err
		}
		if out.GetVersion() != uint64(version+1) || out.GetToken() == "" {
			return "", fmt.Errorf("wrong reply for %d at %d", id, version)
		}
		return out.GetToken(), nil
	}
}
