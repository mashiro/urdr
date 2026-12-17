package main

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestStampedWorkers(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	g, _ := pair(t, 64)
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler(g))
	defer srv.Close()
	cold := "B"
	for g.shard(cold) == g.shard("A") {
		cold += "B"
	}
	write := func(id, key string) string {
		r, e := command(srv.URL).Execute(ctx, item(id, key, "sku"))
		if e != nil {
			t.Fatal(e)
		}
		return r.Token
	}
	hot := write("A", "1")
	blocked := make(chan struct{})
	release := make(chan struct{})
	seen := make(chan uint64, 3)
	apply := func(ctx context.Context, b batch) error {
		if b[0].ID == "A" {
			seen <- b[0].Version
			if b[0].Version == 1 {
				close(blocked)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
			}
		}
		return nil
	}
	a, r := observer(srv.URL, "one", apply, urdr.WithWorkers(2))
	run, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	wg.Go(func() { a.Run(run) })
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	next := write("A", "2")
	if e := r.Await(ctx, write(cold, "1")); e != nil {
		t.Fatal(e)
	}
	for _, token := range []string{hot, next} {
		p, e := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "one", Token: token}.Build())
		if e != nil || p.GetPassed() {
			t.Fatal(p, e)
		}
	}
	if len(seen) != 1 {
		t.Fatal("overlapping hot deliveries")
	}
	close(release)
	if err := r.Await(ctx, next); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || <-seen != 1 || <-seen != 2 {
		t.Fatal("hot delivery order")
	}
	stop()
	wg.Wait()
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
}
