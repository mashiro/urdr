package urdr

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// Exposed is a stream type an EventService sends: a *Stream.
type Exposed interface {
	exposed() (streamType, union string)
}

func (s *Stream[S, E]) exposed() (string, string) {
	return s.typ, string(s.oneof.Parent().FullName())
}

// EventService lets other services follow the events of the stream types it
// exposes. Mount it with urdrv1connect.NewEventServiceHandler; authorize
// subscribers with Connect interceptors.
type EventService struct {
	app *App
	// unions maps each exposed stream type to its event union's full name.
	unions map[string]string
}

var _ urdrv1connect.EventServiceHandler = (*EventService)(nil)

// NewEventService returns an EventService exposing the stream types.
func NewEventService(app *App, streams ...Exposed) *EventService {
	unions := map[string]string{}
	for _, s := range streams {
		typ, union := s.exposed()
		unions[typ] = union
	}
	return &EventService{app: app, unions: unions}
}

// Subscribe implements urdrv1connect.EventServiceHandler.
func (s *EventService) Subscribe(ctx context.Context, req *connect.Request[urdrv1.SubscribeRequest], stream *connect.ServerStream[urdrv1.SubscribeResponse]) error {
	after := req.Msg.GetAfter()
	w := waiter{app: s.app}
	for {
		woken := s.app.wake.wait()
		records, held, err := s.app.store.ReadAfter(ctx, after, batchSize)
		if errors.Is(err, ErrUnknownPosition) {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("no event at %d", after))
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return internal(err)
		}
		for _, r := range records {
			after = r.Position
			union, ok := s.unions[r.Stream.Type]
			if !ok {
				continue
			}
			err := stream.Send(urdrv1.SubscribeResponse_builder{Event: urdrv1.Event_builder{
				StreamType: r.Stream.Type,
				StreamId:   r.Stream.ID,
				Version:    r.Version,
				Position:   r.Position,
				RecordedAt: timestamppb.New(r.RecordedAt),
				Event:      &anypb.Any{TypeUrl: "type.googleapis.com/" + union, Value: r.Data},
			}.Build()}.Build())
			if err != nil {
				return err
			}
		}
		if len(records) == batchSize {
			continue
		}
		if !w.wait(ctx, woken, held) {
			return nil
		}
	}
}
