package relay

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/coord"
)

// recorder is a Signal that records what is published, each Publish
// waiting for gate when it is not nil.
type recorder struct {
	gate chan struct{}
	fail error

	mu        sync.Mutex
	published [][]coord.Notice
}

func (r *recorder) Publish(_ context.Context, ns ...coord.Notice) error {
	if r.gate != nil {
		<-r.gate
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.published = append(r.published, slices.Clone(ns))
	return r.fail
}

func (*recorder) Listen(context.Context, func(coord.Notice)) error {
	return errors.New("not listening")
}

// The notices sent while a Publish runs go together in the next, each
// kind once, and a Publish that fails does not stop the next.
func TestSenderPublishesTogetherWhatWasSentMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{gate: make(chan struct{}), fail: errors.New("lost")}
		s := &Sender{Signal: r}
		s.Send(context.Background(), coord.NoticeEvents)
		synctest.Wait() // the first Publish waits at the gate
		s.Send(context.Background(), coord.NoticeEvents, coord.NoticeAdvanced)
		s.Send(context.Background(), coord.NoticeAdvanced, coord.NoticeEvents, coord.NoticeResumed)
		s.Send(context.Background())
		close(r.gate)
		synctest.Wait()
		want := [][]coord.Notice{{coord.NoticeEvents}, {coord.NoticeEvents, coord.NoticeAdvanced, coord.NoticeResumed}}
		if !slices.EqualFunc(r.published, want, slices.Equal[[]coord.Notice]) {
			t.Errorf("published %v, want %v", r.published, want)
		}
	})
}

// flaky is a Signal whose Listen fails the first times it is called.
type flaky struct {
	failures int
	calls    int
}

func (*flaky) Publish(context.Context, ...coord.Notice) error { return nil }

func (f *flaky) Listen(ctx context.Context, notify func(coord.Notice)) error {
	f.calls++
	if f.calls <= f.failures {
		return errors.New("down")
	}
	notify(coord.NoticeListening)
	notify(coord.NoticeEvents)
	<-ctx.Done()
	return ctx.Err()
}

// Listen calls a Signal's Listen again after it failed, and returns when
// its context ends.
func TestListenListensAgainAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &flaky{failures: 3}
		ctx, cancel := context.WithCancel(t.Context())
		var got []coord.Notice
		failed := 0
		done, heard := make(chan struct{}), make(chan struct{})
		start := time.Now()
		go func() {
			listen(ctx, f, func(n coord.Notice) {
				got = append(got, n)
				if n == coord.NoticeEvents {
					close(heard)
				}
			}, func() { failed++ })
			close(done)
		}()
		<-heard
		if waited := time.Since(start); waited != 3*listenRetry {
			t.Errorf("listening after %v, want %v: a wait after each failure", waited, 3*listenRetry)
		}
		if want := []coord.Notice{coord.NoticeListening, coord.NoticeEvents}; !slices.Equal(got, want) {
			t.Errorf("heard %v, want %v", got, want)
		}
		cancel()
		<-done
		if f.calls != 4 {
			t.Errorf("Listen was called %d times, want 4", f.calls)
		}
		if failed != 3 {
			t.Errorf("told of %d failures, want 3", failed)
		}
	})
}

// slow is a Signal that is listening only after a while, or never, and
// then announces an event.
type slow struct {
	after time.Duration
	fail  bool
}

func (*slow) Publish(context.Context, ...coord.Notice) error { return nil }

func (s *slow) Listen(ctx context.Context, notify func(coord.Notice)) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.after):
	}
	if s.fail {
		return errors.New("down")
	}
	notify(coord.NoticeListening)
	notify(coord.NoticeEvents)
	<-ctx.Done()
	return ctx.Err()
}

// Follow returns once the Signal is listening, without passing on the
// NoticeListening it waited for; when the Signal fails or takes too long
// it returns all the same, and passes on the NoticeListening that comes
// later.
func TestFollowWaitsForTheSignalToListen(t *testing.T) {
	for name, c := range map[string]struct {
		signal coord.Signal
		waited time.Duration
		want   []coord.Notice
	}{
		"listening":   {&slow{after: ListenWait / 2}, ListenWait / 2, []coord.Notice{coord.NoticeEvents}},
		"failing":     {&slow{after: ListenWait / 4, fail: true}, ListenWait / 4, nil},
		"not by then": {&slow{after: 3 * ListenWait}, ListenWait, []coord.Notice{coord.NoticeListening, coord.NoticeEvents}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				var mu sync.Mutex
				var got []coord.Notice
				start := time.Now()
				stopped := Follow(ctx, c.signal, func(n coord.Notice) {
					mu.Lock()
					defer mu.Unlock()
					got = append(got, n)
				})
				if waited := time.Since(start); waited != c.waited {
					t.Errorf("Follow returned after %v, want %v", waited, c.waited)
				}
				mu.Lock()
				if len(got) != 0 && got[0] == coord.NoticeListening {
					t.Errorf("heard %v before Follow returned: the NoticeListening it waited for was passed on", got)
				}
				mu.Unlock()
				// Long enough for the slowest, short of a failing one's
				// next try.
				time.Sleep(3*ListenWait - time.Since(start))
				synctest.Wait()
				mu.Lock()
				if !slices.Equal(got, c.want) {
					t.Errorf("heard %v, want %v", got, c.want)
				}
				mu.Unlock()
				cancel()
				<-stopped
			})
		})
	}
}

func TestInboxKeepsEachNoticeOnce(t *testing.T) {
	b := NewInbox()
	b.Add(coord.NoticeEvents)
	b.Add(coord.NoticeAdvanced)
	b.Add(coord.NoticeEvents)
	select {
	case <-b.Arrived:
	default:
		t.Fatal("the inbox did not tell that notices arrived")
	}
	if got, want := b.Take(), []coord.Notice{coord.NoticeEvents, coord.NoticeAdvanced}; !slices.Equal(got, want) {
		t.Errorf("took %v, want %v", got, want)
	}
	if got := b.Take(); len(got) != 0 {
		t.Errorf("took %v from an empty inbox", got)
	}
}

// outage is Leases that fail while down is set.
type outage struct {
	down  bool
	asked int
}

type held struct{}

func (held) Lost() <-chan struct{}         { return nil }
func (held) Release(context.Context) error { return nil }

func (o *outage) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	o.asked++
	if o.down {
		return nil, false, errors.New("down")
	}
	return held{}, true, nil
}

// After the Leases failed, the Leaser reports none to be had without
// asking them, for leasesRetry; then it asks again.
func TestLeaserLeavesFailingLeasesAloneForAWhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &outage{}
		l := &Leaser{Leases: o}
		ctx := t.Context()
		if _, ok, err := l.Acquire(ctx, "a", 0); err != nil || !ok {
			t.Fatalf("Acquire: %v, %v", ok, err)
		}
		o.down = true
		if _, ok, err := l.Acquire(ctx, "a", 0); err != nil || ok {
			t.Fatalf("Acquire from failing Leases: %v, %v; want no lease and no error", ok, err)
		}
		asked := o.asked
		o.down = false
		if _, held, asked := l.TryAcquire(ctx, "a"); held || asked {
			t.Fatalf("TryAcquire right after a failure: held %v, asked %v; want neither", held, asked)
		}
		if _, ok, _ := l.Acquire(ctx, "a", 0); ok {
			t.Fatal("Acquire right after a failure got a lease")
		}
		if o.asked != asked {
			t.Errorf("the Leases were asked %d more times right after failing, want 0", o.asked-asked)
		}
		time.Sleep(leasesRetry + time.Millisecond)
		if _, held, asked := l.TryAcquire(ctx, "a"); !held || !asked {
			t.Fatalf("TryAcquire after the retry's time: held %v, asked %v; want both", held, asked)
		}

		// A context that ended is the caller's, not the Leases' failing.
		o.down = true
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if _, ok, err := l.Acquire(ended, "a", 0); ok || !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire with a context that ended: %v, %v", ok, err)
		}
		o.down = false
		if _, ok, err := l.Acquire(ctx, "a", 0); err != nil || !ok {
			t.Fatalf("Acquire after a canceled one: %v, %v; want the Leases asked", ok, err)
		}
	})
}

// busy is Leases whose lease is another's until free is set, and that
// answer only after a while when slow is set.
type busy struct {
	free  atomic.Bool
	slow  time.Duration
	asked atomic.Int64
}

func (b *busy) TryAcquire(ctx context.Context, _ string) (coord.Lease, bool, error) {
	b.asked.Add(1)
	if b.slow > 0 {
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(b.slow):
		}
	}
	if !b.free.Load() {
		return nil, false, nil
	}
	return held{}, true, nil
}

// Acquire tries again and again until the lease is free, less and less
// often; with a time to wait within, it gives up after it, with no
// error, so that the caller goes on under its database's lock.
func TestLeaserAcquireWaitsForALeaseHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &busy{}
		l := &Leaser{Leases: b}
		start := time.Now()
		if _, ok, err := l.Acquire(t.Context(), "a", BriefWait); ok || err != nil {
			t.Fatalf("Acquire of a lease held throughout: %v, %v; want no lease and no error", ok, err)
		}
		if waited := time.Since(start); waited != BriefWait {
			t.Errorf("Acquire gave up after %v, want %v", waited, BriefWait)
		}
		if asked := b.asked.Load(); asked < 10 || asked > 20 {
			t.Errorf("the Leases were asked %d times in %v, want every %v at most after the first few", asked, BriefWait, acquireWaitMax)
		}
		go func() {
			time.Sleep(3 * time.Second)
			b.free.Store(true)
		}()
		start = time.Now()
		if _, ok, err := l.Acquire(t.Context(), "a", 0); !ok || err != nil {
			t.Fatalf("Acquire of a lease released after a while: %v, %v", ok, err)
		}
		if waited := time.Since(start); waited < 3*time.Second || waited > 3*time.Second+acquireWaitMax {
			t.Errorf("Acquire returned after %v, want within %v of the release at 3s", waited, acquireWaitMax)
		}
	})
}

// Leases that do not answer cost a call callTimeout, and count as
// failing: the next calls do not wait for them.
func TestLeaserGivesLeasesThatDoNotAnswerUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &busy{slow: time.Hour}
		l := &Leaser{Leases: b}
		start := time.Now()
		if _, ok, err := l.Acquire(t.Context(), "a", 0); ok || err != nil {
			t.Fatalf("Acquire from Leases that do not answer: %v, %v; want no lease and no error", ok, err)
		}
		if waited := time.Since(start); waited != callTimeout {
			t.Errorf("Acquire returned after %v, want %v", waited, callTimeout)
		}
		if _, held, asked := l.TryAcquire(t.Context(), "a"); held || asked {
			t.Errorf("TryAcquire right after: held %v, asked %v; want neither", held, asked)
		}
		if waited := time.Since(start); waited != callTimeout {
			t.Errorf("the next call waited %v more, want none", waited-callTimeout)
		}
	})
}

// stuck is a Signal whose Publish does not return until its context
// ends.
type stuck struct{ waited chan time.Duration }

func (s *stuck) Publish(ctx context.Context, _ ...coord.Notice) error {
	start := time.Now()
	<-ctx.Done()
	s.waited <- time.Since(start)
	return ctx.Err()
}

func (*stuck) Listen(ctx context.Context, _ func(coord.Notice)) error {
	<-ctx.Done()
	return ctx.Err()
}

// A Publish that does not return is given up after callTimeout, or the
// Sender's own Timeout.
func TestSenderGivesAPublishUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sig := &stuck{waited: make(chan time.Duration, 1)}
		(&Sender{Signal: sig}).Send(context.Background(), coord.NoticeEvents)
		if waited := <-sig.waited; waited != callTimeout {
			t.Errorf("Publish was given %v, want %v", waited, callTimeout)
		}
		(&Sender{Signal: sig, Timeout: time.Minute}).Send(context.Background(), coord.NoticeEvents)
		if waited := <-sig.waited; waited != time.Minute {
			t.Errorf("Publish was given %v, want the Sender's minute", waited)
		}
		synctest.Wait()
	})
}

// With an Interval, a Publish begins no sooner than Interval after the
// one before, the notices sent meanwhile going together in it, while the
// first notice after a quiet while is published at once.
func TestSenderPublishesAtMostOnceAnInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		s := &Sender{Signal: r, Interval: 5 * time.Millisecond}
		published := func() int {
			r.mu.Lock()
			defer r.mu.Unlock()
			return len(r.published)
		}
		s.Send(context.Background(), coord.NoticeEvents)
		synctest.Wait()
		if got := published(); got != 1 {
			t.Fatalf("published %d times at once, want 1", got)
		}
		s.Send(context.Background(), coord.NoticeEvents)
		s.Send(context.Background(), coord.NoticeAdvanced)
		time.Sleep(4 * time.Millisecond)
		synctest.Wait()
		if got := published(); got != 1 {
			t.Fatalf("published %d times within the interval, want 1", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		want := [][]coord.Notice{{coord.NoticeEvents}, {coord.NoticeEvents, coord.NoticeAdvanced}}
		if !slices.EqualFunc(r.published, want, slices.Equal[[]coord.Notice]) {
			t.Fatalf("published %v, want %v", r.published, want)
		}
		time.Sleep(time.Second)
		s.Send(context.Background(), coord.NoticeResumed)
		synctest.Wait()
		if got := published(); got != 3 {
			t.Errorf("published %d times after a quiet while, want 3", got)
		}
		time.Sleep(time.Second) // the sender's goroutine ends
	})
}
