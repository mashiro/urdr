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

var hot = []store.StreamRef{{Type: "rows", ID: "ada"}}

func TestRowsAreWantedWhileACommandHasTheirTurn(t *testing.T) {
	t.Parallel()
	e, ctx := New(), context.Background()
	if e.RowsWanted(ctx, hot) {
		t.Error("nobody is there")
	}
	give, err := e.TakeRowTurns(ctx, hot)
	if err != nil {
		t.Fatal(err)
	}
	if !e.RowsWanted(ctx, hot) || e.RowsWanted(ctx, []store.StreamRef{{Type: "rows", ID: "bob"}}) {
		t.Error("only this value is wanted")
	}
	in, end, _, err := e.TakeTurns(ctx, []store.StreamRef{{Type: "account", ID: "a"}})
	if err != nil {
		t.Fatal(err)
	}
	if e.RowsWanted(in, hot) {
		t.Error("a command that another one sends waits for nobody")
	}
	end()
	give()
	if e.RowsWanted(ctx, hot) {
		t.Error("the command has gone")
	}
}

func TestRowsPassOnlyForAShortTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, ctx := New(), context.Background()
		pass := func(want time.Duration) {
			t.Helper()
			took, done := e.LetRowsPass(ctx, hot, PassTime)
			if took != want {
				t.Errorf("the command waited %s; want %s", took, want)
			}
			time.Sleep(time.Millisecond) // The change of the rows.
			done()
		}
		pass(0)
		give, err := e.TakeRowTurns(ctx, hot)
		if err != nil {
			t.Fatal(err)
		}
		pass(PassTime) // The other one does not end.
		if took, done := e.LetRowsPass(ctx, hot, 0); took != 0 {
			t.Errorf("the command waited %s without any time left", took)
		} else {
			done()
		}
		next, start := make(chan struct{}), time.Now()
		go func() {
			defer close(next)
			give, err := e.TakeRowTurns(ctx, hot)
			if err != nil {
				t.Error(err)
				return
			}
			// It decides on what those have changed that waited before it.
			if took := time.Since(start); took != PassTime/2+time.Millisecond {
				t.Errorf("the next one had its turn after %s", took)
			}
			time.Sleep(PassTime)
			give()
		}()
		synctest.Wait()
		time.AfterFunc(PassTime/2, give)
		// Many at once wait for the one command, not for the next or each other.
		var wg sync.WaitGroup
		for range 2 * e.turns.limit {
			wg.Go(func() { pass(PassTime / 2) })
		}
		wg.Wait()
		<-next
		if len(e.turns.streams) != 0 {
			t.Errorf("%d turns are left", len(e.turns.streams))
		}
	})
}

// A command on two values that never gets the second one has not decided. Those
// that wait for it go on at once.
func TestRowsPassACommandThatGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, ctx := New(), context.Background()
		both := []store.StreamRef{hot[0], {Type: "rows", ID: "bob"}}
		give, err := e.TakeRowTurns(ctx, both[1:])
		if err != nil {
			t.Fatal(err)
		}
		waits, cancel := context.WithTimeout(ctx, PassTime/2)
		defer cancel()
		go func() {
			if _, err := e.TakeRowTurns(waits, both); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("err = %v; want DeadlineExceeded", err)
			}
		}()
		synctest.Wait()
		took, done := e.LetRowsPass(ctx, hot, PassTime)
		if took != PassTime/2 {
			t.Errorf("the command waited %s", took)
		}
		done()
		give()
		if len(e.turns.streams) != 0 {
			t.Errorf("%d turns are left", len(e.turns.streams))
		}
	})
}

// Another process gets a moment without a change once in a while, and only as
// long as it is there.
func TestAProcessMakesRoomForAFasterOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, ctx := New(), context.Background()
		pauses := func() (n int) {
			for range 2 * rivalTurns {
				give, err := e.TakeRowTurns(ctx, hot)
				if err != nil {
					t.Fatal(err)
				}
				give()
				if e.RowsWanted(ctx, hot) {
					n++
				}
			}
			time.Sleep(2 * maxPause)
			return n
		}
		if n := pauses(); n != 0 {
			t.Errorf("%d pauses without another process", n)
		}
		e.RowsLost(hot, time.Minute)
		if n := pauses(); n != 2 {
			t.Errorf("%d pauses; want 2", n)
		}
		time.Sleep(rivalTime)
		if n := pauses(); n != 0 {
			t.Errorf("%d pauses after the other process has gone", n)
		}
		e.RowsLost(nil, 0)
		if len(e.turns.rivals) != 0 || len(e.turns.streams) != 0 {
			t.Errorf("%d values and %d turns are left", len(e.turns.rivals), len(e.turns.streams))
		}
	})
}
