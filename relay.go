package urdr

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/store"
)

// Relay publishes events to a message broker through a publish.Publisher,
// sharded across the Cell's event log.
type Relay struct {
	r       *Reactor
	pub     publish.Publisher
	streams map[string]publication
}

func (*Relay) follower() {}

const publishTimeout = 30 * time.Second

// NewRelay registers a broker relay on app. Its progress is stored under name, as
// NewReactor's is. It publishes nothing until Publish names streams.
func NewRelay(app *App, name string, pub publish.Publisher, opts ...ReactorOption) *Relay {
	if pub == nil {
		panic(fmt.Sprintf("urdr: relay %q given a nil Publisher", name))
	}
	l := &Relay{pub: pub, streams: map[string]publication{}}
	l.r = NewReactor(app, name, opts...)
	l.r.relay = l
	return l
}

// Publish configures relay l to publish events of streams.
func Publish(l *Relay, streams ...Exposed) {
	l.r.app.register("adding a stream type to " + l.r.name)
	for _, s := range streams {
		x := s.published()
		l.r.app.requireStream(x.typ)
		if _, ok := l.streams[x.typ]; ok {
			panic(fmt.Sprintf("urdr: relay %q publishes stream type %q twice", l.r.name, x.typ))
		}
		l.streams[x.typ] = x
		l.r.handlers[x.typ] = []reactionHandler{func(ctx context.Context, rec store.Record, _ *cause) error {
			m, ok, err := message(x, rec)
			if err != nil || !ok {
				return err
			}
			return l.publish(ctx, []publish.Message{m})
		}}
	}
}

// Await waits until the relay has published every event named in token.
func (l *Relay) Await(ctx context.Context, token string) error { return l.r.Await(ctx, token) }

func (l *Relay) Skipped(ctx context.Context, after string, limit int) ([]Skipped, string, error) {
	return l.r.Skipped(ctx, after, limit)
}

// Parked is Reactor.Parked for the relay.
func (l *Relay) Parked(ctx context.Context, after string, limit int) ([]Parked, string, error) {
	return l.r.Parked(ctx, after, limit)
}

func (l *Relay) Retry(ctx context.Context, position string) error { return l.r.Retry(ctx, position) }
func (l *Relay) SkipFailed(ctx context.Context, position string) error {
	return l.r.SkipFailed(ctx, position)
}

func (l *Relay) Pause(ctx context.Context) error  { return l.r.Pause(ctx) }
func (l *Relay) Resume(ctx context.Context) error { return l.r.Resume(ctx) }

// SetHandlerVersion is Reactor.SetHandlerVersion for the relay.
func (l *Relay) SetHandlerVersion(ctx context.Context, n int) error {
	return l.r.SetHandlerVersion(ctx, n)
}

func (l *Relay) Err() error { return l.r.Err() }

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
		ID:      rec.Position(),
		Key:     rec.Stream.String(),
		Value:   value,
		Headers: headers,
	}, true, nil
}

func (l *Relay) batch() func(context.Context, []store.Record) (int, error) {
	return func(ctx context.Context, records []store.Record) (int, error) {
		var messages []publish.Message
		var at []int
		end := len(records)
		var failed error
		for j, rec := range records {
			x, ok := l.streams[rec.Stream.Type]
			if !ok {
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
			messages = append(messages, m)
			at = append(at, j)
		}
		if len(messages) == 0 {
			return end, failed
		}
		err := l.publish(ctx, messages)
		if err != nil && len(messages) > 1 && ctx.Err() == nil {
			for k, m := range messages {
				if err = l.publish(ctx, []publish.Message{m}); err != nil {
					return at[k], l.failure(records[at[k]], err)
				}
			}
		}
		if err != nil {
			return at[0], l.failure(records[at[0]], err)
		}
		return end, failed
	}
}

func (l *Relay) failure(rec store.Record, err error) error {
	pos := rec.RemotePosition
	if pos == "" {
		pos = rec.Key().String()
	}
	return engine.ApplyError{Key: rec.Key(), Err: fmt.Errorf("relay %s at %s (%s version %d): %w", l.r.name, pos, rec.Stream, rec.Version, err)}
}

func (l *Relay) publish(ctx context.Context, messages []publish.Message) (err error) {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	t := l.r.app.telemetry
	who := reactorAttrs(l.r)
	ctx, span := t.tracer.Start(ctx, "urdr.publish "+l.r.name, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(append(who, attribute.Int("urdr.messages", len(messages)))...))
	defer func() { t.endReaction(ctx, span, who, int64(len(messages)), err) }()
	return l.pub.Publish(ctx, messages)
}
