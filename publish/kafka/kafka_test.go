package kafka_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/publish/kafka"
	"github.com/mashiro/urdr/publish/publishtest"
)

// cluster starts a Kafka cluster in the test's process (kfake) with the
// topics, each of four partitions, and returns its addresses.
func cluster(t *testing.T, topics ...string) []string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, topics...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()
}

// client returns a client of the cluster.
func client(t *testing.T, addrs []string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	c, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addrs...)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// consume reads n records of the topic from its start.
func consume(t *testing.T, addrs []string, topic string, n int) []*kgo.Record {
	t.Helper()
	c := client(t, addrs, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < n {
		fetches := c.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("consumed %d of %d records: %v", len(records), n, err)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

// The Publisher does what package publish asks of one, on a topic of
// four partitions.
func TestPublisher(t *testing.T) {
	t.Parallel()
	publishtest.TestPublisher(t, func(t *testing.T) publishtest.Broker {
		addrs := cluster(t, "events")
		return publishtest.Broker{
			Publisher: kafka.New(client(t, addrs), "events"),
			Read: func(n int) []publish.Message {
				var out []publish.Message
				for _, r := range consume(t, addrs, "events", n)[:n] {
					m := publish.Message{Key: string(r.Key), Value: r.Value}
					for _, h := range r.Headers {
						if h.Key == publish.HeaderID {
							m.ID = string(h.Value)
							continue
						}
						m.Headers = append(m.Headers, publish.Header{Key: h.Key, Value: string(h.Value)})
					}
					out = append(out, m)
				}
				return out
			},
		}
	})
}

// message returns the message of a stream's event, as a relay makes it.
func message(position int, stream string, version int) publish.Message {
	return publish.Message{
		ID:    strconv.Itoa(position),
		Key:   stream,
		Value: fmt.Appendf(nil, "%s version %d", stream, version),
		Headers: []publish.Header{
			{Key: publish.HeaderStreamType, Value: "cart"},
			{Key: publish.HeaderEvent, Value: "item_added"},
		},
	}
}

func TestPublishProducesEachStreamsEventsToOnePartitionInOrder(t *testing.T) {
	t.Parallel()
	addrs := cluster(t, "events")
	p := kafka.New(client(t, addrs), "events")

	// Three calls, each with events of every stream.
	const streams, calls = 10, 3
	position := 0
	for call := range calls {
		var batch []publish.Message
		for s := range streams {
			position++
			batch = append(batch, message(position, fmt.Sprintf("cart-%d", s), call+1))
		}
		if err := p.Publish(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}

	partitions := map[string]int32{}
	versions := map[string]int{}
	seen := map[string]bool{}
	for _, r := range consume(t, addrs, "events", streams*calls) {
		key := string(r.Key)
		if at, ok := partitions[key]; ok && at != r.Partition {
			t.Errorf("%s's events are in the partitions %d and %d, want one", key, at, r.Partition)
		}
		partitions[key] = r.Partition
		versions[key]++
		if want := fmt.Sprintf("%s version %d", key, versions[key]); string(r.Value) != want {
			t.Errorf("%s's record %d is %q, want %q", key, versions[key], r.Value, want)
		}
		if len(r.Headers) != 3 || r.Headers[0].Key != publish.HeaderID || seen[string(r.Headers[0].Value)] ||
			r.Headers[1].Key != publish.HeaderStreamType || string(r.Headers[1].Value) != "cart" ||
			r.Headers[2].Key != publish.HeaderEvent || string(r.Headers[2].Value) != "item_added" {
			t.Errorf("a record of %s has the headers %v, want its own id and the message's headers", key, r.Headers)
		}
		seen[string(r.Headers[0].Value)] = true
	}
	if len(partitions) != streams {
		t.Errorf("consumed the events of %d streams, want %d", len(partitions), streams)
	}
	used := map[int32]bool{}
	for _, at := range partitions {
		used[at] = true
	}
	if len(used) < 2 {
		t.Errorf("every stream is in one partition, want them spread by key")
	}
}

func TestPublishFailsUntilTheBrokerTakesTheMessages(t *testing.T) {
	t.Parallel()
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	addrs := c.ListenAddrs()
	p := kafka.New(client(t, addrs, kgo.UnknownTopicRetries(0)), "events")
	batch := []publish.Message{message(1, "cart-1", 1), message(2, "cart-1", 2)}

	// No such topic yet.
	if err := p.Publish(t.Context(), batch); err == nil {
		t.Fatal("publishing to a topic that does not exist succeeded")
	} else if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("expected a destination failure, got %v", err)
	}
	if err := c.CreateTopic("events", 4, nil); err != nil {
		t.Fatal(err)
	}
	// The relay calls again with the same messages.
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := p.Publish(t.Context(), batch)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("publishing still fails once the topic exists: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var got []string
	for _, r := range consume(t, addrs, "events", 2) {
		got = append(got, string(r.Headers[0].Value))
	}
	if len(got) != 2 || got[0] != "1" || got[1] != "2" {
		t.Errorf("the topic holds the messages %v, want 1 and 2", got)
	}
}

func TestPublishEndsWithItsContextWhenTheBrokerIsGone(t *testing.T) {
	t.Parallel()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, "events"))
	if err != nil {
		t.Fatal(err)
	}
	p := kafka.New(client(t, c.ListenAddrs()), "events")
	if err := p.Publish(t.Context(), []publish.Message{message(1, "cart-1", 1)}); err != nil {
		t.Fatal(err)
	}
	c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	start := time.Now()
	if err := p.Publish(ctx, []publish.Message{message(2, "cart-1", 2)}); err == nil {
		t.Error("publishing to a cluster that is gone succeeded")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Publish returned %v after its context ended", took-time.Second)
	}
}

func TestNewPanicsWithoutAClientOrATopic(t *testing.T) {
	t.Parallel()
	c, err := kgo.NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for name, call := range map[string]func(){
		"a nil client":   func() { kafka.New(nil, "events") },
		"an empty topic": func() { kafka.New(c, "") },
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
