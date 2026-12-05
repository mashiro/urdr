// Package publish is the contract of what publishes an application's
// events to a message broker, for the services that read them there
// rather than from urdr's EventService: a Publisher, which a relay
// (urdr.NewRelay) hands the events as Messages. An implementation is a
// package under this one: github.com/mashiro/urdr/publish/kafka and
// github.com/mashiro/urdr/publish/redis (Redis Streams).
//
// Publishing is at least once. The relay records how far it has
// published in the database that holds the events, after Publish
// succeeded; when Publish fails, or the process stops before the position
// is recorded, the relay publishes the same events again, as Messages
// with the same IDs. A consumer therefore sees an event more than once,
// and tells by its ID. Nothing a broker does, or fails to do, changes
// what is stored.
package publish

import "context"

// Publisher publishes messages to a broker.
type Publisher interface {
	// Publish publishes the messages, in order, and returns once the
	// broker has them all, or with an error when it may not: the relay
	// then calls it again with messages of the same IDs, beginning with
	// the first of these, so what was published of them is published
	// twice. The messages of one key are to stay in the order given, in
	// one call and from one call to the next, so that a consumer reads
	// each key's messages in order (with those that are repeated after
	// it); messages of different keys need keep no order. The relay does
	// not call Publish again for a key before the call that holds its
	// earlier messages has returned, and may call it from several
	// goroutines at once, each with keys of its own; only Retry of a
	// skipped event (urdr.Relay.Retry) calls it beside the others, for a
	// key they may hold. Publish returns ctx's error once ctx ends,
	// without waiting for the broker.
	Publish(ctx context.Context, messages []Message) error
}

// Message is one event to publish.
type Message struct {
	// ID identifies the event among the events of its application: its
	// position in decimal. The same event has the same ID each time it is
	// published, so a consumer that has handled an ID passes it by.
	ID string
	// Key is the event's stream, as "<stream type>-<stream id>"
	// ("cart-42"): the messages of one key are the events of one stream
	// in the order of their versions, which a broker keeps by sending one
	// key's messages to one partition.
	Key string
	// Value is the event as a serialized urdr.v1.Event, the message
	// EventService's Subscribe sends: its stream, version, position and
	// metadata, and the stream type's event union, or what urdr.Expose
	// translated it into, in an Any.
	Value []byte
	// Headers say what a consumer or a broker may want to read without
	// decoding Value, in a fixed order.
	Headers []Header
}

// Header is one of a Message's headers.
type Header struct {
	Key, Value string
}

// HeaderID is the header, or the field, a Publisher carries a Message's
// ID in on a broker whose messages have no id of their own to set.
const HeaderID = "urdr-id"

// The headers of every Message.
const (
	// HeaderStreamType is the event's stream type ("cart").
	HeaderStreamType = "urdr-stream-type"
	// HeaderEvent is the case of the union in Value that the event is
	// ("item_added"); Subscribe's requests name it after its stream type
	// ("cart.item_added").
	HeaderEvent = "urdr-event"
	// HeaderTraceparent is the W3C traceparent of the command that
	// appended the event. A Message has it only when the command was
	// traced.
	HeaderTraceparent = "traceparent"
)
