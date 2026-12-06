package redis_test

import (
	"fmt"
	"net"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/coord/redis/redistest"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/publish/publishtest"
	urdrredis "github.com/mashiro/urdr/publish/redis"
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

// The Publisher does what package publish asks of one, on a stream of
// the test's own.
func TestPublisher(t *testing.T) {
	t.Parallel()
	c := client(t)
	publishtest.TestPublisher(t, func(t *testing.T) publishtest.Broker {
		stream := redistest.Prefix(t) + ":events"
		return publishtest.Broker{
			Publisher: urdrredis.New(c, stream),
			Read: func(n int) []publish.Message {
				entries, err := c.XRangeN(t.Context(), stream, "-", "+", int64(n)).Result()
				if err != nil {
					t.Fatal(err)
				}
				if len(entries) != n {
					t.Fatalf("the stream holds %d entries, want %d", len(entries), n)
				}
				var out []publish.Message
				for _, e := range entries {
					var m publish.Message
					for name, value := range e.Values {
						v, _ := value.(string)
						switch name {
						case urdrredis.FieldID:
							m.ID = v
						case urdrredis.FieldKey:
							m.Key = v
						case urdrredis.FieldValue:
							m.Value = []byte(v)
						default:
							m.Headers = append(m.Headers, publish.Header{Key: name, Value: v})
						}
					}
					out = append(out, m)
				}
				return out
			},
		}
	})
}

// message returns the message of a stream's event, as a relay makes it.
func message(position int, stream string) publish.Message {
	return publish.Message{
		ID:    strconv.Itoa(position),
		Key:   stream,
		Value: []byte{0x0a, 0xff, byte(position)},
		Headers: []publish.Header{
			{Key: publish.HeaderStreamType, Value: "cart"},
			{Key: publish.HeaderEvent, Value: "item_added"},
		},
	}
}

func TestPublishAddsEachMessageInOrderWithItsFields(t *testing.T) {
	t.Parallel()
	c := client(t)
	stream := redistest.Prefix(t) + ":events"
	p := urdrredis.New(c, stream)

	position := 0
	for range 3 {
		var batch []publish.Message
		for s := range 4 {
			position++
			batch = append(batch, message(position, fmt.Sprintf("cart-%d", s)))
		}
		if err := p.Publish(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}

	entries, err := c.XRange(t.Context(), stream, "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != position {
		t.Fatalf("the stream holds %d entries, want %d", len(entries), position)
	}
	for i, e := range entries {
		want := message(i+1, fmt.Sprintf("cart-%d", i%4))
		fields := map[string]any{
			urdrredis.FieldID: want.ID, urdrredis.FieldKey: want.Key, urdrredis.FieldValue: string(want.Value),
			publish.HeaderStreamType: "cart", publish.HeaderEvent: "item_added",
		}
		if len(e.Values) != len(fields) {
			t.Errorf("entry %d has the fields %v, want %v", i, e.Values, fields)
		}
		for name, value := range fields {
			if e.Values[name] != value {
				t.Errorf("entry %d's %s is %q, want %q", i, name, e.Values[name], value)
			}
		}
	}
}

func TestWithMaxLenTrimsTheStream(t *testing.T) {
	t.Parallel()
	c := client(t)
	stream := redistest.Prefix(t) + ":events"
	p := urdrredis.New(c, stream, urdrredis.WithMaxLen(100))

	const batches, size = 30, 100
	for b := range batches {
		batch := make([]publish.Message, size)
		for i := range batch {
			batch[i] = message(b*size+i+1, "cart-1")
		}
		if err := p.Publish(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}
	n, err := c.XLen(t.Context(), stream).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n < 100 || n >= batches*size/2 {
		t.Errorf("the stream holds %d entries of %d, want about the last 100", n, batches*size)
	}
	last, err := c.XRevRangeN(t.Context(), stream, "+", "-", 1).Result()
	if err != nil || len(last) != 1 || last[0].Values[urdrredis.FieldID] != strconv.Itoa(batches*size) {
		t.Errorf("the last entry is %v (err %v), want the last message", last, err)
	}
}

func TestPublishFailsWithoutRedis(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	if err := urdrredis.New(c, "events").Publish(t.Context(), []publish.Message{message(1, "cart-1")}); err == nil {
		t.Error("publishing to a Redis that is not there succeeded")
	}
}

func TestNewPanicsOnWhatItCannotUse(t *testing.T) {
	t.Parallel()
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer func() { _ = c.Close() }()
	for name, call := range map[string]func(){
		"a nil client":      func() { urdrredis.New(nil, "events") },
		"an empty stream":   func() { urdrredis.New(c, "") },
		"a length of zero":  func() { urdrredis.New(c, "events", urdrredis.WithMaxLen(0)) },
		"a negative length": func() { urdrredis.WithMaxLen(-1) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("New with %s did not panic", name)
				}
			}()
			call()
		}()
	}
}
