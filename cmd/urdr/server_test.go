package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	core "github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestServerConfiguration(t *testing.T) {
	for _, args := range [][]string{{"server", "--backend", "other", "--stream", "cart"}, {"server", "--backend", "postgres"}, {"server", "--backend", "foundationdb", "--stream", "cart"}} {
		var stderr bytes.Buffer
		if run(t.Context(), args, &bytes.Buffer{}, &stderr) == 0 || strings.Contains(stderr.String(), "No help topic") {
			t.Fatal(args, stderr.String())
		}
	}
}

func TestServerCell(t *testing.T) {
	cfg := backend.Postgres{ConnString: postgrestest.Pool(t).Config().ConnString(), StreamTypes: []string{"cart", "order"}}
	testServerCell(t, cfg, cfg.StreamTypes)
}

func testServerCell(t *testing.T, cfg backend.Opener, types []string) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- (&cli{ctx: ctx}).serveCell(ctx, ln, cfg) }()
	c, err := core.Connect(ctx, "http://"+ln.Addr().String(), http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if !slices.Equal(c.StreamTypes(), types) {
		t.Fatal(c.StreamTypes())
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
