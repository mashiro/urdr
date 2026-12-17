//go:build denseprofile

package main

import (
	"context"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestSubscriberSmoke(t *testing.T) {
	if os.Getenv("PROFILE") != "subscriber-race" {
		t.Skip()
	}
	t.Setenv("SUBSCRIBERS", "2")
	t.Setenv("LANE_PROBE", "1")
	t.Setenv("EVENT_TRACE", "1")
	runArm(t, "a12801YF2", 128, 1, "YF2")
}

func TestSubscriberProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	g, _ := pair(t, 64)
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
	var once sync.Once
	apply := func(ctx context.Context, b batch) error {
		if b[0].ID == "A" {
			once.Do(func() { close(blocked) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	a, r := observer(srv.URL, "one", apply)
	b, _ := observer(srv.URL, "one", apply)
	run, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()
	startSubscribers(&wg, run, nil, a, b)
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
	stop()
	wg.Wait()
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
}

type pollLog struct {
	mu   sync.Mutex
	rows [][]any
}

type tracedSubscriber struct {
	context.Context
	worker int
	log    *pollLog
}

// Poll records the actual client pause and the position joining a nonempty call.
func (s tracedSubscriber) Poll(name, position string, start, returned, due, wake int64, expired bool) {
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	s.log.rows = append(s.log.rows, []any{s.worker, name, position, start, returned, due, wake, expired})
}

func startSubscribers(wg *sync.WaitGroup, ctx context.Context, log *pollLog, apps ...*urdr.App) {
	for i, app := range apps {
		run := ctx
		if log != nil {
			run = tracedSubscriber{ctx, i, log}
		}
		wg.Go(func() { app.Run(run) })
	}
}
