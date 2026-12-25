package engine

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

func TestTurnsOfTwoStreamsAreTakenInOneOrder(t *testing.T) {
	t.Parallel()
	var ts turns
	a, b := store.StreamRef{Type: "account", ID: "a"}, store.StreamRef{Type: "account", ID: "b"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := range 8 {
		streams := []store.StreamRef{a, b}
		if i%2 == 1 {
			streams = []store.StreamRef{b, a}
		}
		wg.Go(func() {
			for range 200 {
				_, give, _, err := ts.take(ctx, streams)
				if err != nil {
					t.Error(err)
					return
				}
				give()
			}
		})
	}
	wg.Wait()
	if len(ts.streams) != 0 {
		t.Errorf("%d streams are kept after their commands", len(ts.streams))
	}
}

func TestAWaitForATurnEndsWithItsContext(t *testing.T) {
	t.Parallel()
	var ts turns
	streams := []store.StreamRef{{Type: "account", ID: "a"}}
	_, give, _, err := ts.take(context.Background(), streams)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, _, err := ts.take(ctx, streams); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; want context.Canceled", err)
	}
	give()
	if len(ts.streams) != 0 {
		t.Errorf("%d streams are kept after their commands", len(ts.streams))
	}
}

func TestACommandSentInATurnTakesNone(t *testing.T) {
	t.Parallel()
	var ts turns
	streams := []store.StreamRef{{Type: "account", ID: "a"}}
	ctx, give, _, err := ts.take(context.Background(), streams)
	if err != nil {
		t.Fatal(err)
	}
	defer give()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, nested, _, err := ts.take(ctx, streams)
	if err != nil {
		t.Fatal(err)
	}
	nested()
}

func TestAFullQueueRefusesAtOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ts := turns{limit: 2}
		a, b, c := store.StreamRef{Type: "account", ID: "a"}, store.StreamRef{Type: "account", ID: "b"}, store.StreamRef{Type: "account", ID: "c"}
		give := ts.hold(t, b)
		var order []int
		for i := range 2 {
			go func() {
				give := ts.hold(t, b)
				order = append(order, i)
				give()
			}()
			synctest.Wait()
		}
		for _, streams := range [][]store.StreamRef{{b}, {a, b}, {b, c}} {
			if _, _, _, err := ts.take(t.Context(), streams); !errors.Is(err, errQueueFull) {
				t.Errorf("%v: err = %v, want a full queue", streams, err)
			}
		}
		// A refused pair holds no place on its other stream.
		if ts.streams[a] != nil || ts.streams[c] != nil {
			t.Error("a refused command kept a place on another stream")
		}
		ts.hold(t, a, c)()
		give()
		synctest.Wait()
		if !slices.Equal(order, []int{0, 1}) || len(ts.streams) != 0 {
			t.Errorf("turns in the order %v leave %d streams", order, len(ts.streams))
		}
	})
}

func TestACanceledWaitGivesItsPlaceBack(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ts := turns{limit: 1}
		a, b := store.StreamRef{Type: "account", ID: "a"}, store.StreamRef{Type: "account", ID: "b"}
		give := ts.hold(t, b)
		// The pair takes a and waits for b.
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, _, waited, err := ts.take(ctx, []store.StreamRef{b, a})
			if waited != time.Second {
				t.Errorf("the canceled command waited %v, want 1s", waited)
			}
			done <- err
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		if _, _, _, err := ts.take(t.Context(), []store.StreamRef{b}); !errors.Is(err, errQueueFull) {
			t.Fatalf("err = %v, want a full queue", err)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		// Both places are free again.
		ts.hold(t, a)()
		go func() { ts.hold(t, b)() }()
		synctest.Wait()
		give()
		synctest.Wait()
		if len(ts.streams) != 0 {
			t.Errorf("%d streams are kept after their commands", len(ts.streams))
		}
	})
}

// TestAPairQueuesForOneStreamAtATime has a pair wait for its first stream. It
// has no place at the second, and is refused there when that queue fills up.
func TestAPairQueuesForOneStreamAtATime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ts := turns{limit: 1}
		a, b := store.StreamRef{Type: "account", ID: "a"}, store.StreamRef{Type: "account", ID: "b"}
		giveA := ts.hold(t, a)
		pair := make(chan error, 1)
		go func() {
			_, _, waited, err := ts.take(t.Context(), []store.StreamRef{b, a})
			if waited != time.Second {
				t.Errorf("the pair waited %v, want 1s", waited)
			}
			pair <- err
		}()
		synctest.Wait()
		if ts.streams[b] != nil {
			t.Error("the pair has a place at the stream that it does not wait for")
		}
		if ts.full(t.Context(), []store.StreamRef{b}) || !ts.full(t.Context(), []store.StreamRef{b, a}) {
			t.Error("full does not tell the idle stream from the busy one")
		}
		giveB := ts.hold(t, b)
		go func() { ts.hold(t, b)() }()
		time.Sleep(time.Second)
		giveA()
		if err := <-pair; !errors.Is(err, errQueueFull) {
			t.Errorf("the pair at the second full queue: %v, want a full queue", err)
		}
		if ts.streams[a] != nil {
			t.Error("the refused pair kept its first stream")
		}
		giveB()
		synctest.Wait()
		if len(ts.streams) != 0 {
			t.Errorf("%d streams are kept after their commands", len(ts.streams))
		}
	})
}

// hold takes the turns of the streams and returns what gives them back.
func (ts *turns) hold(t *testing.T, streams ...store.StreamRef) func() {
	t.Helper()
	_, give, _, err := ts.take(t.Context(), streams)
	if err != nil {
		t.Error(err)
		return func() {}
	}
	return give
}
