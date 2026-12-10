package engine

import (
	"context"
	"errors"
	"sync"
	"testing"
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
