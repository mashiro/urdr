// Package coordtest tests implementations of package coord's contract, as
// testing/fstest tests file systems: TestSignal and TestLeases check that
// a Signal and Leases do what the contract asks of them while their
// service is up, and each implementation's own tests run them
// (coord/redis's do).
//
// It also has a Signal and Leases for the tests of what takes them:
// Hub, which is both in the test's memory and works, and ones that fail
// in each way the contract allows (LostSignal, DownSignal, SharedLeases,
// DownLeases, HeldLeases, RevokedLeases). Package storetest runs an
// adapter with them, and what the adapter stores must come out the
// same, only later or with work done twice.
package coordtest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
)

// wait is how long the tests wait for what should happen at once.
const wait = 10 * time.Second

// quiet is how long the tests wait for what should not happen.
const quiet = 200 * time.Millisecond

// TestSignal tests a Signal implementation. makeSignals returns the
// Signals of two processes that share notices with each other and with
// no other test: each call is another pair, on a channel of its own. The
// service the Signals use is up; what an implementation does when it is
// not is for its own tests.
//
// It checks that Listen says it is listening before anything else, that
// what one process publishes reaches every process's Listen, its own
// included, that Listen ends with its context, and that Listen calls
// notify no more once it has returned. A Signal may repeat a notice or
// say again that it is listening, so the tests wait for each notice and
// pass over the others; that an implementation tells of a notice once is
// for its own tests.
//
// The subtests run in parallel, after TestSignal has returned: release
// what makeSignals' Signals share with t.Cleanup, not with a defer in
// the test that calls TestSignal.
func TestSignal(t *testing.T, makeSignals func(t *testing.T) (a, b coord.Signal)) {
	t.Run("PublishReachesEveryProcess", func(t *testing.T) {
		t.Parallel()
		a, b := makeSignals(t)
		ha, hb := listen(t, a), listen(t, b)
		if err := a.Publish(t.Context(), coord.NoticeEvents, coord.NoticeAdvanced); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		ha.all(t, "the publisher's own Listen", coord.NoticeEvents, coord.NoticeAdvanced)
		hb.all(t, "the other process's Listen", coord.NoticeEvents, coord.NoticeAdvanced)
		if err := b.Publish(t.Context(), coord.NoticeCommitted); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		ha.all(t, "the other process's Listen", coord.NoticeCommitted)
		hb.all(t, "the publisher's own Listen", coord.NoticeCommitted)
	})

	t.Run("EveryNoticeIsCarried", func(t *testing.T) {
		t.Parallel()
		a, b := makeSignals(t)
		h := listen(t, b)
		for n := coord.NoticeEvents; n <= coord.NoticeCommitted; n++ {
			if err := a.Publish(t.Context(), n); err != nil {
				t.Fatalf("Publish(%v): %v", n, err)
			}
			h.all(t, "Listen", n)
		}
	})

	t.Run("ListenEndsWithItsContext", func(t *testing.T) {
		t.Parallel()
		a, _ := makeSignals(t)
		ctx, cancel := context.WithCancel(t.Context())
		listening := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- a.Listen(ctx, func(coord.Notice) {
				select {
				case listening <- struct{}{}:
				default:
				}
			})
		}()
		select {
		case <-listening:
		case err := <-done:
			t.Fatalf("Listen returned %v before it was listening", err)
		case <-time.After(wait):
			t.Fatal("Listen did not say it was listening")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Listen returned %v when its context ended, want the context's error", err)
			}
		case <-time.After(wait):
			t.Fatal("Listen did not return when its context ended")
		}
	})

	t.Run("NothingIsToldAfterListenReturned", func(t *testing.T) {
		t.Parallel()
		a, b := makeSignals(t)
		// Both processes publish all the while, a notice every moment, so
		// that notices are on their way whenever a Listen ends.
		stop := make(chan struct{})
		var publishing sync.WaitGroup
		var published atomic.Int64
		for _, sig := range []coord.Signal{a, b} {
			publishing.Go(func() {
				tick := time.NewTicker(time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-stop:
						return
					case <-tick.C:
					}
					if err := sig.Publish(t.Context(), coord.NoticeEvents); err != nil {
						t.Errorf("Publish: %v", err)
						return
					}
					published.Add(1)
				}
			})
		}
		defer func() {
			close(stop)
			publishing.Wait()
		}()
		var late atomic.Int64
		for i := range 20 {
			ctx, cancel := context.WithCancel(t.Context())
			var returned atomic.Bool
			// told is closed once Listen has told of a notice published
			// since it was listening: it is subscribed, and more are on
			// their way.
			told := make(chan struct{})
			var once sync.Once
			done := make(chan error, 1)
			go func() {
				err := a.Listen(ctx, func(n coord.Notice) {
					if returned.Load() {
						late.Add(1)
					}
					if n == coord.NoticeEvents {
						once.Do(func() { close(told) })
					}
				})
				returned.Store(true)
				done <- err
			}()
			select {
			case <-told:
			case err := <-done:
				cancel()
				t.Fatalf("Listen %d returned %v before it told of a notice", i, err)
			case <-time.After(wait):
				cancel()
				t.Fatalf("Listen %d told of none of the notices published within %v (%d so far)", i, wait, published.Load())
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Listen %d returned %v when its context ended, want the context's error", i, err)
				}
			case <-time.After(wait):
				t.Fatalf("Listen %d did not return when its context ended", i)
			}
		}
		// What was on its way when the last Listen returned.
		time.Sleep(quiet)
		if n := late.Load(); n > 0 {
			t.Errorf("notify was called %d times after its Listen had returned", n)
		}
	})
}

// heard is what a Listen call announces.
type heard struct {
	notices chan coord.Notice
}

// listen runs sig.Listen until the test ends, and returns what it hears
// once it is listening.
func listen(t *testing.T, sig coord.Signal) *heard {
	t.Helper()
	h := &heard{notices: make(chan coord.Notice, 256)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = sig.Listen(ctx, func(n coord.Notice) {
			select {
			case h.notices <- n:
			case <-ctx.Done():
			}
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	if got := h.next(t); got != coord.NoticeListening {
		t.Fatalf("the first notice is %v, want NoticeListening", got)
	}
	return h
}

// next waits for the next notice.
func (h *heard) next(t *testing.T) coord.Notice {
	t.Helper()
	select {
	case n := <-h.notices:
		return n
	case <-time.After(wait):
		t.Fatalf("no notice within %v", wait)
		return 0
	}
}

// all waits until each of the notices was heard, in any order, passing
// over the others: a Signal may repeat a notice, bring one late, or say
// again that it is listening.
func (h *heard) all(t *testing.T, who string, notices ...coord.Notice) {
	t.Helper()
	missing := map[coord.Notice]bool{}
	for _, n := range notices {
		missing[n] = true
	}
	timeout := time.After(wait)
	for len(missing) > 0 {
		select {
		case n := <-h.notices:
			delete(missing, n)
		case <-timeout:
			t.Fatalf("%s did not hear %v within %v", who, slices.Collect(maps.Keys(missing)), wait)
		}
	}
}

// TestLeases tests a Leases implementation. makeLeases returns the Leases
// of two processes that share their leases with each other and with no
// other test: each call is another pair. The service the Leases use is
// up; what an implementation does when it is not, and how a lease runs
// out without its holder, is for its own tests.
//
// It checks that a lease is one process's until it is released, that
// each name is a lease of its own, that a released lease is lost, and
// that releasing a lease again takes nothing from the process that
// acquired it since.
//
// The subtests run in parallel, after TestLeases has returned: release
// what makeLeases' Leases share with t.Cleanup, not with a defer in the
// test that calls TestLeases.
func TestLeases(t *testing.T, makeLeases func(t *testing.T) (a, b coord.Leases)) {
	t.Run("ALeaseIsOneHoldersUntilReleased", func(t *testing.T) {
		t.Parallel()
		a, b := makeLeases(t)
		ctx := t.Context()
		held, ok, err := a.TryAcquire(ctx, "reactor")
		if err != nil || !ok {
			t.Fatalf("TryAcquire: %v, %v", ok, err)
		}
		select {
		case <-held.Lost():
			t.Fatal("a lease just acquired is lost")
		default:
		}
		for name, leases := range map[string]coord.Leases{"the other process": b, "its own process": a} {
			if _, ok, err := leases.TryAcquire(ctx, "reactor"); err != nil || ok {
				t.Fatalf("TryAcquire by %s while the lease is held: %v, %v; want it refused", name, ok, err)
			}
		}
		// Another name is another lease.
		other, ok, err := b.TryAcquire(ctx, "other")
		if err != nil || !ok {
			t.Fatalf("TryAcquire of another name: %v, %v", ok, err)
		}
		defer func() { _ = other.Release(ctx) }()

		if err := held.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		select {
		case <-held.Lost():
		case <-time.After(wait):
			t.Fatal("a released lease's Lost is not closed")
		}
		taken, ok, err := b.TryAcquire(ctx, "reactor")
		if err != nil || !ok {
			t.Fatalf("TryAcquire after the release: %v, %v", ok, err)
		}
		defer func() { _ = taken.Release(ctx) }()
		// Releasing the first again does not take the second's away.
		if err := held.Release(ctx); err != nil {
			t.Fatalf("Release again: %v", err)
		}
		if _, ok, err := a.TryAcquire(ctx, "reactor"); err != nil || ok {
			t.Fatalf("TryAcquire after a stale Release: %v, %v; want it refused", ok, err)
		}
		select {
		case <-taken.Lost():
			t.Fatal("a stale Release lost the lease acquired since")
		default:
		}
	})

	t.Run("OnlyOneOfManyAcquires", func(t *testing.T) {
		t.Parallel()
		a, b := makeLeases(t)
		ctx := t.Context()
		const callers = 16
		var wg sync.WaitGroup
		leases := make(chan coord.Lease, callers)
		for i := range callers {
			wg.Go(func() {
				from := a
				if i%2 == 1 {
					from = b
				}
				l, ok, err := from.TryAcquire(ctx, "contended")
				if err != nil {
					t.Errorf("TryAcquire: %v", err)
					return
				}
				if ok {
					leases <- l
				}
			})
		}
		wg.Wait()
		close(leases)
		acquired := len(leases)
		for l := range leases {
			_ = l.Release(ctx)
		}
		if acquired != 1 {
			t.Errorf("%d of %d callers acquired the lease at once, want 1", acquired, callers)
		}
	})
}

// ErrDown is the error of the Signal and Leases that fail.
var ErrDown = errors.New("coordtest: the service is down")

// LostSignal is a Signal that loses every notice: Publish succeeds, and
// Listen says it is listening and then tells of nothing.
type LostSignal struct {
	// Published counts the calls of Publish.
	Published atomic.Int64
}

// Publish implements coord.Signal.
func (s *LostSignal) Publish(context.Context, ...coord.Notice) error {
	s.Published.Add(1)
	return nil
}

// Listen implements coord.Signal.
func (s *LostSignal) Listen(ctx context.Context, notify func(coord.Notice)) error {
	notify(coord.NoticeListening)
	<-ctx.Done()
	return ctx.Err()
}

// DownSignal is a Signal that fails: Publish and Listen return ErrDown,
// or Listen its context's error once that has ended.
type DownSignal struct {
	// Published counts the calls of Publish.
	Published atomic.Int64
}

// Publish implements coord.Signal.
func (s *DownSignal) Publish(context.Context, ...coord.Notice) error {
	s.Published.Add(1)
	return ErrDown
}

// Listen implements coord.Signal.
func (*DownSignal) Listen(ctx context.Context, _ func(coord.Notice)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrDown
}

// SharedLeases gives every caller the lease it asks for, so that every
// process believes it holds it, as processes that stall for longer than
// their leases last do.
type SharedLeases struct {
	// Granted counts the leases given.
	Granted atomic.Int64
}

// TryAcquire implements coord.Leases.
func (l *SharedLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	l.Granted.Add(1)
	return sharedLease{}, true, nil
}

type sharedLease struct{}

func (sharedLease) Lost() <-chan struct{}         { return nil }
func (sharedLease) Release(context.Context) error { return nil }

// DownLeases is a Leases that fails: TryAcquire returns ErrDown.
type DownLeases struct {
	// Asked counts the calls of TryAcquire.
	Asked atomic.Int64
}

// TryAcquire implements coord.Leases.
func (l *DownLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	l.Asked.Add(1)
	return nil, false, ErrDown
}

// HeldLeases never gives a lease: another process holds each one
// whenever it is asked for, as a busy reactor that releases its lease
// and takes it again at once does to one that asks every so often.
type HeldLeases struct{}

// TryAcquire implements coord.Leases.
func (HeldLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	return nil, false, nil
}

// RevokedLeases gives every caller a lease, as SharedLeases does, and
// every lease it gave or gives is lost once Revoke is called. The zero
// value is ready to use.
type RevokedLeases struct {
	mu      sync.Mutex
	lost    chan struct{}
	revoked bool
}

// channel returns the channel that is closed once Revoke is called.
func (l *RevokedLeases) channel() chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lost == nil {
		l.lost = make(chan struct{})
	}
	return l.lost
}

// Revoke makes every lease lost.
func (l *RevokedLeases) Revoke() {
	lost := l.channel()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.revoked {
		l.revoked = true
		close(lost)
	}
}

// TryAcquire implements coord.Leases.
func (l *RevokedLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	return revokedLease{l.channel()}, true, nil
}

type revokedLease struct{ lost chan struct{} }

func (l revokedLease) Lost() <-chan struct{}       { return l.lost }
func (revokedLease) Release(context.Context) error { return nil }
