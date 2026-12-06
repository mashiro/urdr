// Package redis publishes an application's events to a Redis stream, on
// github.com/redis/go-redis/v9: a publish.Publisher for a relay
// (urdr.NewRelay). It is apart from github.com/mashiro/urdr/coord/redis,
// which coordinates urdr's own processes and holds nothing; an
// application may use either or both, on one Redis or on two.
//
//	c := redis.NewClient(&redis.Options{Addr: "localhost:6379", ContextTimeoutEnabled: true})
//	relay := urdr.NewRelay(app, "redis", urdrredis.New(c, "cart-events"))
//	urdr.Publish(relay, carts)
//
// Each event is one entry (XADD) with the fields FieldID (the message's
// ID), FieldKey (the event's stream, "cart-42"), FieldValue (the
// serialized urdr.v1.Event) and the message's headers under their own
// names. The messages of one call are added in one MULTI, so Redis has
// all of them or none.
//
// Redis gives the entries their ids. The events' positions cannot be the
// ids: Redis refuses an id below the stream's last, and a relay in
// partitions, or one retrying a skipped event, adds events out of the
// order of their positions. Publishing is at least once, so consumers
// pass by an entry whose FieldID they have handled.
//
// A Redis stream is one log, so every stream's events stay in order for
// a consumer that reads it alone (XREAD, or a consumer group of one);
// the consumers of a larger group share the entries without regard for
// their keys. The stream grows until it is trimmed: WithMaxLen trims it
// as entries are added.
package redis

import (
	"context"

	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr/publish"
)

// The fields of an entry, beside the message's headers.
const (
	// FieldID is the message's ID.
	FieldID = publish.HeaderID
	// FieldKey is the message's key: the event's stream.
	FieldKey = "urdr-key"
	// FieldValue is the message's value: the serialized urdr.v1.Event.
	FieldValue = "urdr-value"
)

// Option configures New.
type Option func(*publisher)

// WithMaxLen keeps about the last n entries of the stream, trimming the
// older ones as entries are added (XADD's MAXLEN ~ n, which may keep a
// few more): a consumer further behind than that misses events. Without
// it, the stream is not trimmed. It panics when n is not positive.
func WithMaxLen(n int64) Option {
	if n <= 0 {
		panic("redis: WithMaxLen takes a positive length")
	}
	return func(p *publisher) { p.maxLen = n }
}

type publisher struct {
	client redis.UniversalClient
	stream string
	maxLen int64
}

// New returns a Publisher that adds to the Redis stream with the client,
// which the application closes. Give the client ContextTimeoutEnabled
// (redis.Options), so that Publish returns once its context ends rather
// than after the client's ReadTimeout. It panics on a nil client or an
// empty stream.
func New(c redis.UniversalClient, stream string, opts ...Option) publish.Publisher {
	if c == nil {
		panic("redis: New given a nil client")
	}
	if stream == "" {
		panic("redis: New given no stream")
	}
	p := &publisher{client: c, stream: stream}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Publish implements publish.Publisher: it adds the messages to the
// stream in one transaction.
func (p *publisher) Publish(ctx context.Context, messages []publish.Message) error {
	_, err := p.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, m := range messages {
			values := make([]any, 0, 2*(len(m.Headers)+3))
			values = append(values, FieldID, m.ID, FieldKey, m.Key, FieldValue, m.Value)
			for _, h := range m.Headers {
				values = append(values, h.Key, h.Value)
			}
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: p.stream, MaxLen: p.maxLen, Approx: p.maxLen > 0, Values: values})
		}
		return nil
	})
	return err
}
