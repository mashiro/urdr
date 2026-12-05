package relay

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/store"
)

// recorder is a Signal that records what is published, each Publish
// waiting for gate when it is not nil.
type recorder struct {
	gate chan struct{}
	fail error

	mu        sync.Mutex
	published [][]store.Notice
}

func (r *recorder) Publish(_ context.Context, ns ...store.Notice) error {
	if r.gate != nil {
		<-r.gate
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.published = append(r.published, slices.Clone(ns))
	return r.fail
}

func (*recorder) Listen(context.Context, func(store.Notice)) error {
	return errors.New("not listening")
}

// The notices sent while a Publish runs go together in the next, each
// kind once, and a Publish that fails does not stop the next.
func TestSenderPublishesTogetherWhatWasSentMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{gate: make(chan struct{}), fail: errors.New("lost")}
		s := &Sender{Signal: r}
		s.Send(store.NoticeEvents)
		synctest.Wait() // the first Publish waits at the gate
		s.Send(store.NoticeEvents, store.NoticeAdvanced)
		s.Send(store.NoticeAdvanced, store.NoticeEvents, store.NoticeResumed)
		s.Send()
		close(r.gate)
		synctest.Wait()
		want := [][]store.Notice{{store.NoticeEvents}, {store.NoticeEvents, store.NoticeAdvanced, store.NoticeResumed}}
		if !slices.EqualFunc(r.published, want, slices.Equal[[]store.Notice]) {
			t.Errorf("published %v, want %v", r.published, want)
		}
	})
}

// flaky is a Signal whose Listen fails the first times it is called.
type flaky struct {
	failures int
	calls    int
}

func (*flaky) Publish(context.Context, ...store.Notice) error { return nil }

func (f *flaky) Listen(ctx context.Context, notify func(store.Notice)) error {
	f.calls++
	if f.calls <= f.failures {
		return errors.New("down")
	}
	notify(store.NoticeListening)
	notify(store.NoticeEvents)
	<-ctx.Done()
	return ctx.Err()
}

// Listen calls a Signal's Listen again after it failed, and returns when
// its context ends.
func TestListenListensAgainAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &flaky{failures: 3}
		ctx, cancel := context.WithCancel(t.Context())
		var got []store.Notice
		done, heard := make(chan struct{}), make(chan struct{})
		start := time.Now()
		go func() {
			Listen(ctx, f, func(n store.Notice) {
				got = append(got, n)
				if n == store.NoticeEvents {
					close(heard)
				}
			})
			close(done)
		}()
		<-heard
		if waited := time.Since(start); waited != 3*listenRetry {
			t.Errorf("listening after %v, want %v: a wait after each failure", waited, 3*listenRetry)
		}
		if want := []store.Notice{store.NoticeListening, store.NoticeEvents}; !slices.Equal(got, want) {
			t.Errorf("heard %v, want %v", got, want)
		}
		cancel()
		<-done
		if f.calls != 4 {
			t.Errorf("Listen was called %d times, want 4", f.calls)
		}
	})
}

func TestInboxKeepsEachNoticeOnce(t *testing.T) {
	b := NewInbox()
	b.Add(store.NoticeEvents)
	b.Add(store.NoticeAdvanced)
	b.Add(store.NoticeEvents)
	select {
	case <-b.Arrived:
	default:
		t.Fatal("the inbox did not tell that notices arrived")
	}
	if got, want := b.Take(), []store.Notice{store.NoticeEvents, store.NoticeAdvanced}; !slices.Equal(got, want) {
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

func (o *outage) Acquire(context.Context, string) (store.Lease, error) {
	o.asked++
	if o.down {
		return nil, errors.New("down")
	}
	return held{}, nil
}

func (o *outage) TryAcquire(context.Context, string) (store.Lease, bool, error) {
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
		if _, ok, err := l.Acquire(ctx, "a"); err != nil || !ok {
			t.Fatalf("Acquire: %v, %v", ok, err)
		}
		o.down = true
		if _, ok, err := l.Acquire(ctx, "a"); err != nil || ok {
			t.Fatalf("Acquire from failing Leases: %v, %v; want no lease and no error", ok, err)
		}
		asked := o.asked
		o.down = false
		if _, held, asked := l.TryAcquire(ctx, "a"); held || asked {
			t.Fatalf("TryAcquire right after a failure: held %v, asked %v; want neither", held, asked)
		}
		if _, ok, _ := l.Acquire(ctx, "a"); ok {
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
		if _, ok, err := l.Acquire(ended, "a"); ok || !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire with a context that ended: %v, %v", ok, err)
		}
		o.down = false
		if _, ok, err := l.Acquire(ctx, "a"); err != nil || !ok {
			t.Fatalf("Acquire after a canceled one: %v, %v; want the Leases asked", ok, err)
		}
	})
}
