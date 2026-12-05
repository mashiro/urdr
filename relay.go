package urdr

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/store"
)

// Relay publishes events to a message broker through a publish.Publisher,
// after they are stored, for the services that read them there rather
// than from an EventService. It runs as a reactor does: under a lease,
// from the position it recorded in the database, retrying what fails.
// Each event is published at least once, and a stream's events in the
// order of their versions: an event is published again when publishing
// failed after the broker took it, or when the process stopped before the
// position was recorded, as a publish.Message with the same ID.
type Relay struct {
	r       *Reactor
	pub     publish.Publisher
	streams map[string]publication
}

func (*Relay) follower() {}

// NewRelay registers a relay that publishes with pub the events Publish
// names. Its name shares the namespace of projections and reactors, and
// the options are a reactor's: WithPartitions publishes in n partitions at
// the same time, each the events of its own streams, and WithGiveUpAfter
// gives up on an event that could not be published for that long. Status
// and AdminService list a relay among the reactors. It panics on a nil
// Publisher.
func NewRelay(app *App, name string, pub publish.Publisher, opts ...ReactorOption) *Relay {
	if pub == nil {
		panic(fmt.Sprintf("urdr: relay %q given a nil Publisher", name))
	}
	l := &Relay{pub: pub, streams: map[string]publication{}}
	l.r = NewReactor(app, name, opts...)
	l.r.relay = l
	return l
}

// Publish makes the relay publish the stream types' events: a *Stream's
// as its event union, upcast, or Expose's translation of them, without
// the events it leaves out. Each is published as the urdr.v1.Event an
// EventService sends, with its stream as the key. Authorized's check is
// for subscribers, and does not apply. It panics if the relay already
// publishes a stream type.
func Publish(l *Relay, streams ...Exposed) {
	l.r.app.register("adding a stream type to " + l.r.name)
	for _, s := range streams {
		x := s.published()
		if _, ok := l.streams[x.typ]; ok {
			panic(fmt.Sprintf("urdr: relay %q publishes stream type %q twice", l.r.name, x.typ))
		}
		l.streams[x.typ] = x
		// Retry publishes one event, as a reactor reacts to one.
		l.r.handlers[x.typ] = []reactionHandler{func(ctx context.Context, rec store.Record, _ *cause) error {
			m, ok, err := message(x, rec)
			if err != nil || !ok {
				return err
			}
			return l.pub.Publish(ctx, []publish.Message{m})
		}}
	}
}

// Skipped returns the events the relay gave up on (SkipFailed,
// WithGiveUpAfter), in position order.
func (l *Relay) Skipped(ctx context.Context) ([]Skipped, error) {
	return l.r.Skipped(ctx)
}

// Retry publishes an event the relay gave up on, now, and forgets that it
// did when the Publisher has it. It is NotFound when the event was not
// skipped. The event is published after later events of its stream.
func (l *Relay) Retry(ctx context.Context, position uint64) error {
	return l.r.Retry(ctx, position)
}

// SkipFailed gives up on the event at the position, which the relay (one
// of its partitions) keeps failing to publish, as Reactor.SkipFailed does:
// it records it as skipped and goes on after it. With position 0 it skips
// the event the relay fails on, when one partition does.
func (l *Relay) SkipFailed(ctx context.Context, position uint64) error {
	return l.r.SkipFailed(ctx, position)
}

// Err returns an error the relay is retrying in this process, or nil.
func (l *Relay) Err() error {
	return l.r.Err()
}

// message returns a stored event as the relay publishes it, or false when
// it is left out.
func message(x publication, rec store.Record) (publish.Message, bool, error) {
	data, c, ok, err := x.encode(rec)
	if err != nil || !ok {
		return publish.Message{}, false, err
	}
	value, err := proto.Marshal(x.event(rec, data))
	if err != nil {
		return publish.Message{}, false, err
	}
	headers := []publish.Header{
		{Key: publish.HeaderStreamType, Value: rec.Stream.Type},
		{Key: publish.HeaderEvent, Value: c},
	}
	if remote(rec.TraceContext).IsValid() {
		headers = append(headers, publish.Header{Key: publish.HeaderTraceparent, Value: rec.TraceContext})
	}
	return publish.Message{
		ID:      strconv.FormatUint(rec.Position, 10),
		Key:     rec.Stream.String(),
		Value:   value,
		Headers: headers,
	}, true, nil
}

// batch returns what a partition does with the events it reads: it
// publishes those of its streams in one call of the Publisher, and is
// done with them all once the Publisher has them. When the call fails,
// the failure is the batch's first message's, and the partition publishes
// that message alone next, so that the event it then fails on, which an
// operator may skip, is the one the Publisher does not take. An event that
// cannot be made a message fails by itself, after those before it are
// published.
func (l *Relay) batch(i int) store.ReactFunc {
	r := l.r
	alone := false
	return func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		var messages []publish.Message
		// first is the record of the first message, end the record after
		// the last one looked at, and failed why that one is no message.
		first, end := 0, len(records)
		var failed error
		for j, rec := range records {
			x, ok := l.streams[rec.Stream.Type]
			if !ok || r.partitions > 1 && r.partition(rec.Stream) != i {
				continue
			}
			m, ok, err := message(x, rec)
			if err != nil {
				end, failed = j, l.failure(rec, err)
				break
			}
			if !ok {
				continue
			}
			if len(messages) == 0 {
				first = j
			}
			messages = append(messages, m)
			if alone {
				end = j + 1
				break
			}
		}
		if len(messages) > 0 {
			if err := l.publish(ctx, i, messages); err != nil {
				alone = true
				// The events before the first message are passed.
				return first, nil, l.failure(records[first], err)
			}
			alone = false
		}
		return end, nil, failed
	}
}

// failure is the error of the relay failing on an event.
func (l *Relay) failure(rec store.Record, err error) error {
	return engine.ApplyError{Position: rec.Position, Err: fmt.Errorf("relay %s at position %d (%s version %d): %w", l.r.name, rec.Position, rec.Stream, rec.Version, err)}
}

// publish hands the Publisher a partition's messages, in a span.
func (l *Relay) publish(ctx context.Context, partition int, messages []publish.Message) (err error) {
	t := l.r.app.telemetry
	who := reactorAttrs(l.r, partition)
	ctx, span := t.tracer.Start(ctx, "urdr.publish "+l.r.name, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(append(who, attribute.Int("urdr.messages", len(messages)))...))
	defer func() {
		attrs := metric.WithAttributes(who...)
		if err != nil {
			fail(span, err)
			t.failed.Add(ctx, 1, attrs)
		} else {
			t.applied.Add(ctx, int64(len(messages)), attrs)
		}
		span.End()
	}()
	return l.pub.Publish(ctx, messages)
}
