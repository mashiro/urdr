// Package publishtest tests implementations of package publish's
// contract, as testing/fstest tests file systems: TestPublisher checks
// that a Publisher does what a relay counts on while its broker is up,
// and each implementation's own tests run it (publish/kafka's and
// publish/redis's do).
package publishtest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/mashiro/urdr/publish"
)

// Broker is one test's Publisher and what reads back what it published.
type Broker struct {
	// Publisher publishes to a topic, stream or queue that no other test
	// uses.
	Publisher publish.Publisher

	// Read returns the first n messages the broker holds, as a consumer
	// reads them: each key's messages in the order the broker keeps them
	// in, with the ID, Key, Value and Headers they were published with
	// (the headers in any order, without publish.HeaderID where the
	// broker carries the ID as a header). It fails the test when the
	// broker does not have n messages within a while.
	Read func(n int) []publish.Message
}

// TestPublisher tests a Publisher implementation. makeBroker returns a
// Publisher on a broker that is up, and what reads it, each time it is
// called; what an implementation does when its broker is not up is for
// its own tests.
//
// It checks that Publish returns once the broker has every message,
// with what it was published with; that the messages of one key stay in
// the order given, in one call, from one call to the next and while
// other goroutines publish other keys; that messages published again
// come again with the same IDs; and that Publish returns an error for a
// context that has ended.
//
// The subtests run in parallel, after TestPublisher has returned:
// release what makeBroker's Brokers share (a client, a server) with
// t.Cleanup, not with a defer in the test that calls TestPublisher.
func TestPublisher(t *testing.T, makeBroker func(t *testing.T) Broker) {
	t.Run("EachKeysMessagesStayInOrder", func(t *testing.T) {
		t.Parallel()
		b := makeBroker(t)
		const keys, calls = 10, 3
		position := 0
		var want []publish.Message
		for range calls {
			var batch []publish.Message
			for k := range keys {
				position++
				batch = append(batch, message(position, fmt.Sprintf("cart-%d", k)))
			}
			if err := b.Publisher.Publish(t.Context(), batch); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			want = append(want, batch...)
		}
		check(t, b.Read(len(want)), want)
	})

	t.Run("GoroutinesPublishKeysOfTheirOwnAtOnce", func(t *testing.T) {
		t.Parallel()
		b := makeBroker(t)
		const publishers, calls, each = 4, 5, 3
		var mu sync.Mutex
		var want []publish.Message
		var wg sync.WaitGroup
		for p := range publishers {
			wg.Go(func() {
				for call := range calls {
					var batch []publish.Message
					for i := range each {
						// Two keys for each goroutine, and positions of its own.
						batch = append(batch, message(p*1000+call*each+i+1, fmt.Sprintf("cart-%d-%d", p, i%2)))
					}
					if err := b.Publisher.Publish(t.Context(), batch); err != nil {
						t.Errorf("Publish: %v", err)
						return
					}
					mu.Lock()
					want = append(want, batch...)
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		check(t, b.Read(len(want)), want)
	})

	t.Run("MessagesPublishedAgainKeepTheirIDs", func(t *testing.T) {
		t.Parallel()
		b := makeBroker(t)
		batch := []publish.Message{message(1, "cart-1"), message(2, "cart-2"), message(3, "cart-1")}
		// As a relay does when the process stopped before it recorded its
		// position: the same events again, from the first.
		for range 2 {
			if err := b.Publisher.Publish(t.Context(), batch); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}
		check(t, b.Read(2*len(batch)), append(slices.Clone(batch), batch...))
	})

	t.Run("PublishEndsWithItsContext", func(t *testing.T) {
		t.Parallel()
		b := makeBroker(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := b.Publisher.Publish(ctx, []publish.Message{message(1, "cart-1")}); err == nil {
			t.Error("publishing with a context that ended succeeded")
		}
	})
}

// message returns the message of a stream's event at the position, as a
// relay makes it.
func message(position int, stream string) publish.Message {
	return publish.Message{
		ID:    strconv.Itoa(position),
		Key:   stream,
		Value: []byte{0x0a, 0xff, 0x00, byte(position), byte(position >> 8)},
		Headers: []publish.Header{
			{Key: publish.HeaderStreamType, Value: "cart"},
			{Key: publish.HeaderEvent, Value: "item_added"},
			{Key: publish.HeaderTraceparent, Value: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
		},
	}
}

// check fails the test unless got has, for each key, want's messages of
// the key in want's order, with what they were published with.
func check(t *testing.T, got, want []publish.Message) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("the broker has %d messages, want %d", len(got), len(want))
	}
	byKey := func(ms []publish.Message) map[string][]publish.Message {
		out := map[string][]publish.Message{}
		for _, m := range ms {
			out[m.Key] = append(out[m.Key], m)
		}
		return out
	}
	gotBy, wantBy := byKey(got), byKey(want)
	if len(gotBy) != len(wantBy) {
		t.Errorf("the broker has the messages of %d keys, want %d", len(gotBy), len(wantBy))
	}
	for key, ws := range wantBy {
		gs := gotBy[key]
		if len(gs) != len(ws) {
			t.Errorf("the broker has %d messages of %s, want %d", len(gs), key, len(ws))
			continue
		}
		for i, w := range ws {
			g := gs[i]
			if g.ID != w.ID {
				t.Errorf("message %d of %s has the id %s, want %s: the key's messages are not in the order given", i, key, g.ID, w.ID)
				continue
			}
			if string(g.Value) != string(w.Value) {
				t.Errorf("message %s of %s has the value %x, want %x", w.ID, key, g.Value, w.Value)
			}
			sorted := func(hs []publish.Header) []publish.Header {
				hs = slices.Clone(hs)
				slices.SortFunc(hs, func(a, b publish.Header) int { return compare(a.Key+"\x00"+a.Value, b.Key+"\x00"+b.Value) })
				return hs
			}
			if !slices.Equal(sorted(g.Headers), sorted(w.Headers)) {
				t.Errorf("message %s of %s has the headers %v, want %v", w.ID, key, g.Headers, w.Headers)
			}
		}
	}
}

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
