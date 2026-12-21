package run_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/run/foundationdb"
	"github.com/mashiro/urdr/run/postgres"
)

func runOpen(t *testing.T, open run.OpenCell, raw string) error {
	t.Helper()
	t.Setenv("DATABASE_URL", raw)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return run.Run(ctx, run.Config{
		Open: open, StreamTypes: []string{"task"},
		App: func(urdr.Cell, ...urdr.Option) (*urdr.App, run.Server) { panic("unexpected app") },
	})
}

func TestDatabaseURLErrors(t *testing.T) {
	for _, tc := range []struct {
		open run.OpenCell
		raw  string
	}{
		{postgres.Open, "fdb://secret"},
		{postgres.Open, "postgres://user:secret@localhost/db#other"},
		{postgres.Open, "postgres://user:secret@localhost/db?pool_max_conns=bad"},
		{foundationdb.Open, "postgres://user:secret@host/db"},
		{foundationdb.Open, "fdb://tasks?source=secret&shards=%xx"},
		{foundationdb.Open, "fdb://tasks?source=secret&shards=0"},
		{foundationdb.Open, "fdb://tasks?source=id&shards=2&shard=secret"},
	} {
		cell, err := tc.open(t.Context(), tc.raw, []string{"task"})
		if cell != nil || err == nil || !strings.HasPrefix(err.Error(), "invalid database URL: ") || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "DATABASE_URL") {
			t.Errorf("direct open: %v", err)
			continue
		}
		if got := runOpen(t, tc.open, tc.raw); got == nil || got.Error() != "DATABASE_URL: "+err.Error() {
			t.Errorf("Run: %v", got)
		}
	}
}

func TestConnectionErrorIsNotAURLError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		if c, err := ln.Accept(); err == nil {
			_ = c.Close()
		}
	}()
	err = runOpen(t, postgres.Open, "postgres://user:secret@"+ln.Addr().String()+"/db?sslmode=disable")
	if err == nil || strings.Contains(err.Error(), "URL") || strings.Contains(err.Error(), "secret") || err == context.DeadlineExceeded {
		t.Fatalf("connection failure: %v", err)
	}
}
