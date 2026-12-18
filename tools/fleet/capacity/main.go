//go:build fdb

// Command capacity serves the Fleet cart workload with the public FDB client.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
)

const (
	clusterFile = "/tmp/fdb.cluster"
	shards      = 64
)

func shard(id string) int { return int(store.Shard(store.StreamRef{Type: "cart", ID: id}, shards)) }

type addCommand = urdr.Command[loadcart.State, *load.AddItemRequest]

func cartCommand(client urdr.ClusterClient) *addCommand {
	carts := urdr.NewStream[loadcart.State, *load.CartEvent](urdr.ConnectClient(client), "cart")
	carts.SnapshotEvery(1, "load-cart-binary-v1")
	carts.SnapshotWith(loadcart.Encode, loadcart.Decode)
	return load.NewLoadServiceAddItemCommand(carts, loadcart.State.Add)
}

func add(ctx context.Context, cmd *addCommand, id string) (string, error) {
	req := load.AddItemRequest_builder{CartId: id, CommandId: "once", Sku: "sku", Quantity: 2}.Build()
	out, err := cmd.ExecuteSpeculative(ctx, req)
	if err != nil {
		return "", err
	}
	if out.Version != 1 || out.State.Items != 2 || out.Token == "" {
		return "", errors.New("unexpected cart result")
	}
	return out.Token, nil
}

func health(mux *http.ServeMux) {
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
}

func joined(client urdr.ClusterClient, slot int) http.Handler {
	mux := http.NewServeMux()
	health(mux)
	cmd := cartCommand(client)
	mux.HandleFunc("POST /add/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if shard(id)%2 != slot {
			http.Error(w, "wrong slot", 409)
			return
		}
		token, err := add(r.Context(), cmd, id)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		_, _ = fmt.Fprint(w, token)
	})
	return mux
}

func router(routes string) (http.Handler, error) {
	var peers []*httputil.ReverseProxy
	for _, s := range strings.Split(routes, ",") {
		u, err := url.Parse(s)
		if err != nil || u.Scheme != "http" || u.Host == "" {
			return nil, errors.New("invalid cart endpoint")
		}
		peers = append(peers, httputil.NewSingleHostReverseProxy(u))
	}
	if len(peers) != 2 {
		return nil, errors.New("expected two cart endpoints")
	}
	mux := http.NewServeMux()
	health(mux)
	mux.HandleFunc("POST /add/{id}", func(w http.ResponseWriter, r *http.Request) {
		peers[shard(r.PathValue("id"))%2].ServeHTTP(w, r)
	})
	return mux, nil
}

func main() {
	addr := flag.String("listen", "", "HTTP address")
	domain := flag.String("domain", "", "domain")
	source := flag.String("source", "", "source")
	slot := flag.Int("write-slot", -1, "shard parity")
	flag.Parse()
	if *slot < 0 || *slot > 1 || *addr == "" {
		log.Fatal("missing slot or address")
	}
	c, err := foundationdb.Open(clusterFile, *domain, *source, shards, "cart")
	if err != nil {
		log.Fatal(err)
	}
	if err := serveCapacity(*addr, joined(c, *slot), nil); err != nil {
		log.Fatal(err)
	}
}
