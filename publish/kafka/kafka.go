// Package kafka publishes an application's events to a Kafka topic, on
// github.com/twmb/franz-go: a publish.Publisher for a relay
// (urdr.NewRelay).
//
//	c, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092"))
//	relay := urdr.NewRelay(app, "kafka", kafka.New(c, "cart-events"))
//	urdr.Publish(relay, carts)
//
// Each event is one record: its key is the event's stream
// ("cart-42"), its value the serialized urdr.v1.Event, and its headers
// the message's, after publish.HeaderID with the message's ID. The
// client's partitioner chooses the partition from the key (franz-go's
// default does, as Kafka's own clients do), so a stream's events are in
// one partition, in the order of their versions.
//
// Publishing is at least once: a record the relay could not record as
// published is produced again, so consumers pass by a record whose
// publish.HeaderID they have handled. The client must keep franz-go's
// idempotent producer, its default (not kgo.DisableIdempotentWrite): it
// is what keeps a partition's records in order, and unrepeated, when the
// client sends a request again.
//
// A relay publishes to one topic. For several, register a relay for each,
// with the stream types that go there.
package kafka

import (
	"context"
	"errors"
	"sync"

	"connectrpc.com/connect/v2"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mashiro/urdr/publish"
)

type publisher struct {
	client *kgo.Client
	topic  string
}

// New returns a Publisher that produces to the topic with the client,
// which the application closes. The topic must exist, unless the client
// and the brokers create topics (kgo.AllowAutoTopicCreation). It panics
// on a nil client or an empty topic.
func New(c *kgo.Client, topic string) publish.Publisher {
	if c == nil {
		panic("kafka: New given a nil client")
	}
	if topic == "" {
		panic("kafka: New given no topic")
	}
	return &publisher{client: c, topic: topic}
}

// Publish implements publish.Publisher: it produces the messages and
// waits until the brokers have acknowledged them all, or ctx ends. The
// records it leaves when ctx ends are still produced, in order, unless
// the client gives up on them.
func (p *publisher) Publish(ctx context.Context, messages []publish.Message) error {
	records := make([]*kgo.Record, len(messages))
	for i, m := range messages {
		headers := make([]kgo.RecordHeader, 0, len(m.Headers)+1)
		headers = append(headers, kgo.RecordHeader{Key: publish.HeaderID, Value: []byte(m.ID)})
		for _, h := range m.Headers {
			headers = append(headers, kgo.RecordHeader{Key: h.Key, Value: []byte(h.Value)})
		}
		records[i] = &kgo.Record{Topic: p.topic, Key: []byte(m.Key), Value: m.Value, Headers: headers}
	}
	// ProduceSync waits for the records even after ctx ends, and franz-go
	// retries a record until it is produced unless the client is told
	// otherwise.
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed error
	wg.Add(len(records))
	for _, r := range records {
		p.client.Produce(ctx, r, func(_ *kgo.Record, err error) {
			if err != nil {
				mu.Lock()
				if failed == nil {
					failed = err
				}
				mu.Unlock()
			}
			wg.Done()
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		// A bad record can be isolated by splitting the batch.
		if failed == nil || ctx.Err() != nil || errors.Is(failed, kerr.MessageTooLarge) ||
			errors.Is(failed, kerr.RecordListTooLarge) || errors.Is(failed, kerr.InvalidRecord) {
			return failed
		}
		return connect.NewError(connect.CodeUnavailable, failed.Error()).WithCause(failed)
	case <-ctx.Done():
		return ctx.Err()
	}
}
