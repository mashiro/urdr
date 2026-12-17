//go:build denseprofile

package main

import (
	"context"
	"encoding/binary"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestSubscriberCap(t *testing.T) {
	g := gateway{capSpare: true}
	tails, lanes := make([]fdb.FutureByteSlice, 12), make([]fdb.FutureByteSlice, 12)
	for i := range tails {
		tails[i] = readyValue{}
		lanes[i] = readyValue{}
	}
	tails[11] = readyValue{pending: true}
	hit := readyValue{raw: binary.BigEndian.AppendUint64(nil, 1)}
	tails[0], tails[6], tails[7] = hit, hit, hit
	check := func(n int, want ...int) {
		s := g.inspect(t.Context(), "n", time.Now(), 9, 1, tails, lanes)
		if s.Checked != n || s.Pending != 1 || !slices.Equal(s.Other, want) {
			t.Fatal(s)
		}
	}
	check(8, 0, 6)
	tails[6] = readyValue{}
	check(8, 0)
	tails[2] = hit
	check(4, 0, 2)
}

func TestSubscriberWake(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := newWake(ctx, nil)
	started := make(chan struct{})
	pull := func(c context.Context) error {
		if _, ok := c.(interface {
			Wake(string, string, func(context.Context) error)
		}); ok {
			t.Error("recursive")
		}
		close(started)
		<-c.Done()
		return c.Err()
	}
	w.Wake("one", "lost", pull)
	for _, pos := range []string{"a", "b"} {
		w.record(&spareSample{Name: "one", ticket: pos, Other: []int{2, 3}})
		w.Wake("one", pos, pull)
		w.Wake("one", pos, pull)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no wake")
	}
	cancel()
	w.wait()
	if w.started != 1 || w.busy != 1 {
		t.Fatal(w)
	}
}

func TestSubscriberWakeSmoke(t *testing.T) {
	t.Setenv("WAKE_MODE", "3")
	t.Setenv("SUBSCRIBERS", "1")
	t.Setenv("EVENT_TRACE", "1")
	runArm(t, "a12802YF2", 128, 1, "YF2")
}

// TestSubscriberWakeStop cancels from the helper after its SQL commit.
// Restart with all notifications lost and let the regular loop drain.
func TestSubscriberWakeStop(t *testing.T) {
	ctx, timeout := context.WithTimeout(t.Context(), 8*time.Second)
	defer timeout()
	g, b := pair(t, 64)
	run, stop := context.WithCancel(ctx)
	defer stop()
	w := newWake(run, &pollLog{})
	g.spare = w.record
	g.capSpare = true
	g.turns.Store("wake", new(atomic.Uint64))
	srv := httptest.NewServer(handler(g))
	defer srv.Close()
	ids := profileIDs(g, 4, 'U')[1:]
	tokens := map[string]string{}
	for _, id := range ids {
		out, e := command(srv.URL).Execute(ctx, item(id, "once", "sku"))
		if e != nil {
			t.Fatal(e)
		}
		tokens[id] = out.Token
	}
	db := profileReports(t)
	app, _ := observer(srv.URL, "wake", func(c context.Context, x batch) error {
		if x[0].ID == ids[0] {
			<-c.Done()
			return c.Err()
		}
		if x[0].ID != ids[1] {
			t.Error(x[0].ID)
		}
		_, e := project(c, db, "wake", x)
		if e != nil {
			t.Error(e)
		}
		stop()
		return e
	})
	app.Run(w)
	w.wait()
	if w.started != 1 || ctx.Err() != nil {
		t.Fatal(w.started, ctx.Err())
	}
	p, e := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "wake", Token: tokens[ids[1]]}.Build())
	if e != nil || p.GetPassed() {
		t.Fatal(p, e)
	}
	b.now = func() time.Time { return time.Now().Add(lease + 2*skew) }
	other := httptest.NewServer(handler(b))
	defer other.Close()
	var dup atomic.Int32
	restart, r := observer(other.URL, "wake", func(c context.Context, x batch) error {
		n, e := project(c, db, "wake", x)
		dup.Add(int32(n))
		return e
	})
	again, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { restart.Run(again) })
	for _, token := range tokens {
		if err := r.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	wg.Wait()
	if dup.Load() != 1 {
		t.Fatal(dup.Load())
	}
	reconcile(t, b, db, tokens, map[string]*subscription{"wake": {}})
}
