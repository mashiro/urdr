package redisstore_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/redisstore"
	"github.com/mashiro/urdr/redisstore/redistest"
	"github.com/mashiro/urdr/store"
)

// client returns a client of the tests' Redis, or skips the test when
// there is none: urdr's mise.toml installs no Redis, and mise run
// test:redis, which does, runs these.
func client(t *testing.T) *redis.Client {
	t.Helper()
	if !redistest.Available() {
		t.Skipf("no Redis to test against: %s is not set and redis-server is not on PATH (mise run test:redis installs one)", redistest.EnvURL)
	}
	return redistest.Client(t)
}

// heard collects what a Listen call announces.
type heard struct {
	mu sync.Mutex
	ns []store.Notice
	ch chan struct{}
}

// listen runs sig.Listen until the test ends, and returns what it hears
// once it is listening, with a channel that gets Listen's error.
func listen(t *testing.T, sig store.Signal) (*heard, <-chan error) {
	t.Helper()
	h := &heard{ch: make(chan struct{}, 64)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- sig.Listen(ctx, func(n store.Notice) {
			h.mu.Lock()
			h.ns = append(h.ns, n)
			h.mu.Unlock()
			h.ch <- struct{}{}
		})
	}()
	t.Cleanup(func() {
		cancel()
	})
	if got := h.next(t); got != store.NoticeListening {
		t.Fatalf("the first notice is %v, want NoticeListening", got)
	}
	return h, done
}

// next waits for the next notice.
func (h *heard) next(t *testing.T) store.Notice {
	t.Helper()
	select {
	case <-h.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("no notice within 5 seconds")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.ns[0]
	h.ns = h.ns[1:]
	return n
}

// quiet fails the test if a notice arrives within the time.
func (h *heard) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-h.ch:
		t.Fatalf("an unexpected notice: %v", h.ns)
	case <-time.After(d):
	}
}

func TestSignalReachesEveryProcessOnce(t *testing.T) {
	t.Parallel()
	c := client(t)
	prefix := redisstore.WithPrefix(redistest.Prefix(t))
	// Two values on a prefix are two processes.
	a, b := redisstore.Signal(c, prefix), redisstore.Signal(c, prefix)
	elsewhere := redisstore.Signal(c, redisstore.WithPrefix(redistest.Prefix(t)))
	ha, _ := listen(t, a)
	hb, _ := listen(t, b)
	he, _ := listen(t, elsewhere)

	if err := a.Publish(t.Context(), store.NoticeEvents, store.NoticeAdvanced); err != nil {
		t.Fatal(err)
	}
	for _, h := range []*heard{ha, hb} {
		if got := []store.Notice{h.next(t), h.next(t)}; got[0] != store.NoticeEvents || got[1] != store.NoticeAdvanced {
			t.Fatalf("heard %v, want events and advanced", got)
		}
	}
	// The publisher's own listener hears it once, not again from Redis,
	// and another prefix's not at all.
	ha.quiet(t, 200*time.Millisecond)
	he.quiet(t, 0)

	if err := b.Publish(t.Context(), store.NoticeCommitted); err != nil {
		t.Fatal(err)
	}
	if got := ha.next(t); got != store.NoticeCommitted {
		t.Fatalf("heard %v, want committed", got)
	}
}

// A subscriber whose connection ends hears nothing more; Listen says so
// by returning.
func TestSignalListenFailsWithItsConnection(t *testing.T) {
	t.Parallel()
	admin := client(t)
	// A client of its own, named, so that only its connections are
	// ended: the tests share the server.
	opts, err := redis.ParseURL(redistest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	opts.ClientName = redistest.Prefix(t)
	c := redis.NewClient(opts)
	t.Cleanup(func() { _ = c.Close() })
	sig := redisstore.Signal(c, redisstore.WithPrefix(redistest.Prefix(t)))
	_, done := listen(t, sig)

	deadline := time.Now().Add(5 * time.Second)
	for {
		list, err := admin.ClientList(t.Context()).Result()
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.SplitSeq(list, "\n") {
			if !strings.Contains(line, "name="+opts.ClientName+" ") {
				continue
			}
			for field := range strings.FieldsSeq(line) {
				if id, ok := strings.CutPrefix(field, "id="); ok {
					// Gone already is fine.
					_ = admin.Do(t.Context(), "CLIENT", "KILL", "ID", id).Err()
				}
			}
		}
		select {
		case err := <-done:
			if err == nil || errors.Is(err, context.Canceled) {
				t.Fatalf("Listen returned %v, want the connection's failure", err)
			}
			// Published with no subscriber left to hear it: lost, without
			// an error.
			if err := sig.Publish(t.Context(), store.NoticeEvents); err != nil {
				t.Fatalf("publishing to no subscriber: %v", err)
			}
			return
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("Listen did not return after its connection was killed")
		}
	}
}

func TestSignalPublishFailsWithoutRedis(t *testing.T) {
	t.Parallel()
	c := client(t)
	sig := redisstore.Signal(c, redisstore.WithPrefix(redistest.Prefix(t)))
	_ = c.Close()
	if err := sig.Publish(t.Context(), store.NoticeEvents); err == nil {
		t.Fatal("Publish on a closed client succeeded")
	}
	if err := sig.Listen(t.Context(), func(store.Notice) {}); err == nil {
		t.Fatal("Listen on a closed client succeeded")
	}
}

func TestLeaseIsOneHoldersUntilReleased(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx := t.Context()
	prefix := redisstore.WithPrefix(redistest.Prefix(t))
	a, b := redisstore.Leases(c, prefix), redisstore.Leases(c, prefix)

	held, ok, err := a.TryAcquire(ctx, "reactor")
	if err != nil || !ok {
		t.Fatalf("TryAcquire: %v, %v", ok, err)
	}
	if _, ok, err := b.TryAcquire(ctx, "reactor"); err != nil || ok {
		t.Fatalf("a second TryAcquire: %v, %v; want it refused", ok, err)
	}
	// Another name, and the same name under another prefix, are other
	// leases.
	other, ok, err := b.TryAcquire(ctx, "other")
	if err != nil || !ok {
		t.Fatalf("TryAcquire of another name: %v, %v", ok, err)
	}
	defer func() { _ = other.Release(ctx) }()
	elsewhere, ok, err := redisstore.Leases(c, redisstore.WithPrefix(redistest.Prefix(t))).TryAcquire(ctx, "reactor")
	if err != nil || !ok {
		t.Fatalf("TryAcquire under another prefix: %v, %v", ok, err)
	}
	defer func() { _ = elsewhere.Release(ctx) }()

	// Acquire waits for the release.
	got := make(chan store.Lease, 1)
	go func() {
		l, err := b.Acquire(ctx, "reactor")
		if err != nil {
			t.Error(err)
		}
		got <- l
	}()
	select {
	case <-got:
		t.Fatal("Acquire returned while the lease was held")
	case <-time.After(100 * time.Millisecond):
	}
	if err := held.Release(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held.Lost():
	case <-time.After(5 * time.Second):
		t.Fatal("a released lease's Lost is not closed")
	}
	select {
	case l := <-got:
		// Releasing the first again does not take the second's away.
		if err := held.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := a.TryAcquire(ctx, "reactor"); err != nil || ok {
			t.Fatalf("TryAcquire after a stale Release: %v, %v; want it refused", ok, err)
		}
		_ = l.Release(ctx)
	case <-time.After(5 * time.Second):
		t.Fatal("Acquire did not return after the release")
	}
}

func TestLeaseIsExtendedWhileHeldAndRunsOutOtherwise(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx := t.Context()
	name := redistest.Prefix(t)
	prefix := redisstore.WithPrefix(name)
	leases := redisstore.Leases(c, prefix, redisstore.WithTTL(300*time.Millisecond))

	held, ok, err := leases.TryAcquire(ctx, "sequencer")
	if err != nil || !ok {
		t.Fatalf("TryAcquire: %v, %v", ok, err)
	}
	// Held for several times its time: its holder extends it.
	time.Sleep(time.Second)
	select {
	case <-held.Lost():
		t.Fatal("the lease was lost while its holder extended it")
	default:
	}
	if _, ok, err := leases.TryAcquire(ctx, "sequencer"); err != nil || ok {
		t.Fatalf("TryAcquire of a lease held past its time: %v, %v; want it refused", ok, err)
	}

	// The key gone, as after Redis lost it: the holder finds out, and
	// its Release leaves the next holder's lease alone.
	if err := c.Del(ctx, name+":lease:sequencer").Err(); err != nil {
		t.Fatal(err)
	}
	next, ok, err := leases.TryAcquire(ctx, "sequencer")
	if err != nil || !ok {
		t.Fatalf("TryAcquire after the key was lost: %v, %v", ok, err)
	}
	select {
	case <-held.Lost():
	case <-time.After(5 * time.Second):
		t.Fatal("the first holder did not find its lease lost")
	}
	if err := held.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := leases.TryAcquire(ctx, "sequencer"); err != nil || ok {
		t.Fatalf("TryAcquire after the first holder's Release: %v, %v; want the next holder's lease kept", ok, err)
	}
	if err := next.Release(ctx); err != nil {
		t.Fatal(err)
	}

	// A key whose holder is gone runs out by itself.
	if err := c.Set(ctx, name+":lease:sequencer", "gone", 200*time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	actx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	last, err := leases.Acquire(actx, "sequencer")
	if err != nil {
		t.Fatalf("Acquire of a lease whose holder is gone: %v", err)
	}
	_ = last.Release(ctx)
}

func TestLeasesFailWithoutRedis(t *testing.T) {
	t.Parallel()
	c := client(t)
	leases := redisstore.Leases(c, redisstore.WithPrefix(redistest.Prefix(t)))
	_ = c.Close()
	if _, _, err := leases.TryAcquire(t.Context(), "reactor"); err == nil {
		t.Fatal("TryAcquire on a closed client succeeded")
	}
	if _, err := leases.Acquire(t.Context(), "reactor"); err == nil {
		t.Fatal("Acquire on a closed client succeeded")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := redisstore.Leases(client(t)).Acquire(ctx, "reactor"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire with a context that ended: %v", err)
	}
}

// Listen returns as soon as its context ends, not when the server next
// sends something.
func TestSignalListenEndsWithItsContext(t *testing.T) {
	t.Parallel()
	sig := redisstore.Signal(client(t), redisstore.WithPrefix(redistest.Prefix(t)))
	ctx, cancel := context.WithCancel(t.Context())
	listening := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- sig.Listen(ctx, func(store.Notice) {
			select {
			case listening <- struct{}{}:
			default:
			}
		})
	}()
	<-listening
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Listen returned %v, want the context's error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Listen did not return within 2 seconds of its context ending")
	}
}
