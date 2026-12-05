package redisstore_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/redisstore"
	"github.com/mashiro/urdr/redisstore/redistest"
	"github.com/mashiro/urdr/store"
)

// client returns a client of the tests' Redis, or skips the test when
// there is none, so that go test ./... needs no Redis: mise.toml installs
// one, and mise run test fails without it.
func client(t *testing.T) *redis.Client {
	t.Helper()
	if !redistest.Available() {
		t.Skipf("no Redis to test against: %s is not set and redis-server is not on PATH (mise install installs one)", redistest.EnvURL)
	}
	return redistest.Client(t)
}

// unreachable returns a client of an address nothing listens on.
func unreachable(t *testing.T) *redis.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// silent returns a client of a server that accepts connections and never
// answers, as a Redis that hangs, or one behind a network that drops its
// packets, does.
func silent(t *testing.T) *redis.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	c := redis.NewClient(&redis.Options{Addr: ln.Addr().String()})
	t.Cleanup(func() {
		_ = c.Close()
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	return c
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

// A subscriber whose connection ends subscribes again, and says that it
// is listening again: what was published meanwhile is lost to it.
func TestSignalListenSubscribesAgainAfterItsConnectionEnds(t *testing.T) {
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
	prefix := redisstore.WithPrefix(redistest.Prefix(t))
	sig, other := redisstore.Signal(c, prefix), redisstore.Signal(admin, prefix)
	h, done := listen(t, sig)

	killed := 0
	deadline := time.Now().Add(5 * time.Second)
	for killed == 0 {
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
					if admin.Do(t.Context(), "CLIENT", "KILL", "ID", id).Err() == nil {
						killed++
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the subscriber's connection was not found")
		}
	}
	// While it has no subscription it still hears what its own value
	// publishes.
	if err := sig.Publish(t.Context(), store.NoticeAdvanced); err != nil {
		t.Fatal(err)
	}
	var got []store.Notice
	for len(got) < 2 {
		got = append(got, h.next(t))
	}
	slices.Sort(got)
	if want := []store.Notice{store.NoticeListening, store.NoticeAdvanced}; !slices.Equal(got, want) {
		t.Fatalf("heard %v after the connection was killed, want %v in either order", got, want)
	}
	// Subscribed again: another process's notices arrive.
	if err := other.Publish(t.Context(), store.NoticeEvents); err != nil {
		t.Fatal(err)
	}
	if got := h.next(t); got != store.NoticeEvents {
		t.Fatalf("heard %v, want events", got)
	}
	select {
	case err := <-done:
		t.Fatalf("Listen returned %v, want it to go on", err)
	default:
	}
}

// Without Redis, Publish fails, and the value's own Listen calls get what
// it publishes all the same: a process learns of its own changes at once
// whatever becomes of Redis.
func TestSignalTellsItsOwnListenersWithoutRedis(t *testing.T) {
	t.Parallel()
	sig := redisstore.Signal(unreachable(t), redisstore.WithPrefix(redistest.Prefix(t)))
	ctx, cancel := context.WithCancel(t.Context())
	got := make(chan store.Notice, 8)
	done := make(chan error, 1)
	go func() { done <- sig.Listen(ctx, func(n store.Notice) { got <- n }) }()
	// Listen registers its listener before anything else; a Publish
	// that came before it did is repeated.
	deadline := time.Now().Add(5 * time.Second)
	for heard := false; !heard; {
		if err := sig.Publish(t.Context(), store.NoticeEvents); err == nil {
			t.Fatal("Publish without Redis succeeded")
		}
		select {
		case n := <-got:
			if n != store.NoticeEvents {
				t.Fatalf("heard %v, want events: there is no subscription to be listening on", n)
			}
			heard = true
		case err := <-done:
			t.Fatalf("Listen returned %v, want it to go on without Redis", err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("Listen heard nothing of its own value's Publish within 5 seconds")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Listen returned %v, want the context's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Listen did not return within 5 seconds of its context ending")
	}
}

// A Publish that runs while a Listen call returns does not call that
// call's notify afterwards. Not parallel: it keeps the processors busy,
// which the tests that count on time would feel.
func TestSignalTellsNothingAfterListenReturned(t *testing.T) {
	sig := redisstore.Signal(unreachable(t), redisstore.WithPrefix(redistest.Prefix(t)))
	stop := make(chan struct{})
	var publishing sync.WaitGroup
	for range 4 {
		publishing.Go(func() {
			// Only what Publish tells the value's own listeners, before
			// it reaches for Redis: a context that has ended keeps it
			// from dialing.
			ended, cancel := context.WithCancel(context.Background())
			cancel()
			for {
				select {
				case <-stop:
					return
				default:
					_ = sig.Publish(ended, store.NoticeEvents)
				}
			}
		})
	}
	var late atomic.Int64
	for range 300 {
		ctx, cancel := context.WithCancel(t.Context())
		var returned atomic.Bool
		heard := make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = sig.Listen(ctx, func(store.Notice) {
				if returned.Load() {
					late.Add(1)
				}
				select {
				case heard <- struct{}{}:
				default:
				}
			})
			returned.Store(true)
		}()
		<-heard
		cancel()
		<-done
	}
	close(stop)
	publishing.Wait()
	if n := late.Load(); n > 0 {
		t.Errorf("notify was called %d times after its Listen had returned", n)
	}
}

// A Redis that accepts connections and never answers costs each call of
// the adapters (relay) about a second, not its client's timeouts and
// retries; and the Leases then count as failing, so that the next calls
// do not wait at all.
func TestARedisThatNeverAnswersCostsLittle(t *testing.T) {
	t.Parallel()
	const atMost = 2500 * time.Millisecond
	t.Run("leases", func(t *testing.T) {
		t.Parallel()
		leaser := &relay.Leaser{Leases: redisstore.Leases(silent(t))}
		start := time.Now()
		if _, held, asked := leaser.TryAcquire(t.Context(), "reactor"); held || asked {
			t.Fatalf("TryAcquire: held %v, asked %v; want neither", held, asked)
		}
		if took := time.Since(start); took > atMost {
			t.Errorf("TryAcquire took %v, want at most %v", took, atMost)
		}
		start = time.Now()
		if _, ok, err := leaser.Acquire(t.Context(), "reactor", 0); ok || err != nil {
			t.Fatalf("Acquire right after: %v, %v; want no lease and no error", ok, err)
		}
		if took := time.Since(start); took > 100*time.Millisecond {
			t.Errorf("Acquire right after took %v, want no wait", took)
		}
	})
	t.Run("publish", func(t *testing.T) {
		t.Parallel()
		sig := &timed{Signal: redisstore.Signal(silent(t)), took: make(chan time.Duration, 1)}
		(&relay.Sender{Signal: sig}).Send(store.NoticeEvents)
		select {
		case took := <-sig.took:
			if took > atMost {
				t.Errorf("Publish took %v, want at most %v", took, atMost)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Publish did not return within 30 seconds")
		}
	})
	t.Run("listen", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		stopped := relay.Follow(ctx, redisstore.Signal(silent(t)), func(n store.Notice) {
			t.Errorf("heard %v from a Redis that never answers", n)
		})
		if took := time.Since(start); took > atMost {
			t.Errorf("the wait for the Signal to listen took %v, want at most %v", took, atMost)
		}
		cancel()
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Fatal("Listen did not return within 2 seconds of its context ending")
		}
	})
}

// timed is a Signal that tells how long each Publish took.
type timed struct {
	store.Signal
	took chan time.Duration
}

func (s *timed) Publish(ctx context.Context, ns ...store.Notice) error {
	start := time.Now()
	err := s.Signal.Publish(ctx, ns...)
	s.took <- time.Since(start)
	return err
}

// acquire waits for the lease, as the adapters do: by trying again.
func acquire(ctx context.Context, leases store.Leases, name string) (store.Lease, error) {
	for {
		l, ok, err := leases.TryAcquire(ctx, name)
		if err != nil || ok {
			return l, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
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

	// It is free again only once released.
	got := make(chan store.Lease, 1)
	go func() {
		l, err := acquire(ctx, b, "reactor")
		if err != nil {
			t.Error(err)
		}
		got <- l
	}()
	select {
	case <-got:
		t.Fatal("the lease was taken while it was held")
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
		t.Fatal("the lease was not taken after the release")
	}
}

func TestLeaseIsExtendedWhileHeldAndRunsOutOtherwise(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx := t.Context()
	name := redistest.Prefix(t)
	prefix := redisstore.WithPrefix(name)
	// Its holder takes it for lost when it could not extend it for two
	// thirds of this, which a busy machine must not make it miss.
	leases := redisstore.Leases(c, prefix, redisstore.WithTTL(600*time.Millisecond))

	held, ok, err := leases.TryAcquire(ctx, "sequencer")
	if err != nil || !ok {
		t.Fatalf("TryAcquire: %v, %v", ok, err)
	}
	// Held for several times its time: its holder extends it.
	time.Sleep(2 * time.Second)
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
	last, err := acquire(actx, leases, "sequencer")
	if err != nil {
		t.Fatalf("taking a lease whose holder is gone: %v", err)
	}
	_ = last.Release(ctx)
}

// failing is a go-redis hook that fails the scripts (a lease's
// extension) while it is set.
type failing struct{ atomic.Bool }

func (*failing) DialHook(next redis.DialHook) redis.DialHook { return next }

func (*failing) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (f *failing) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if name := cmd.Name(); f.Load() && (name == "evalsha" || name == "eval") {
			err := errors.New("the network is down")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

// A holder that can no longer extend its lease finds it lost while the
// key is still its own: before another process can take the lease, not
// after.
func TestLeaseIsLostBeforeItRunsOut(t *testing.T) {
	t.Parallel()
	plain := client(t)
	opts, err := redis.ParseURL(redistest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opts)
	t.Cleanup(func() { _ = c.Close() })
	down := &failing{}
	c.AddHook(down)
	ctx := t.Context()
	name := redistest.Prefix(t)
	const ttl = 1500 * time.Millisecond
	leases := redisstore.Leases(c, redisstore.WithPrefix(name), redisstore.WithTTL(ttl))
	held, ok, err := leases.TryAcquire(ctx, "reactor")
	if err != nil || !ok {
		t.Fatalf("TryAcquire: %v, %v", ok, err)
	}
	// Extended at least once, then never again.
	time.Sleep(ttl/3 + 100*time.Millisecond)
	down.Store(true)
	select {
	case <-held.Lost():
	case <-time.After(2 * ttl):
		t.Fatal("the lease whose holder could not extend it was not lost")
	}
	left, err := plain.PTTL(ctx, name+":lease:reactor").Result()
	if err != nil {
		t.Fatal(err)
	}
	if left <= 0 {
		t.Fatalf("the lease was lost only once its key had run out (PTTL %v), want it lost before", left)
	}
	if _, ok, err := redisstore.Leases(plain, redisstore.WithPrefix(name)).TryAcquire(ctx, "reactor"); err != nil || ok {
		t.Fatalf("TryAcquire by another process when the lease was lost: %v, %v; want it refused, the key being the holder's still", ok, err)
	}
}

func TestLeasesFailWithoutRedis(t *testing.T) {
	t.Parallel()
	c := client(t)
	leases := redisstore.Leases(c, redisstore.WithPrefix(redistest.Prefix(t)))
	_ = c.Close()
	if _, _, err := leases.TryAcquire(t.Context(), "reactor"); err == nil {
		t.Fatal("TryAcquire on a closed client succeeded")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := redisstore.Leases(client(t)).TryAcquire(ctx, "reactor"); !errors.Is(err, context.Canceled) {
		t.Fatalf("TryAcquire with a context that ended: %v", err)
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
