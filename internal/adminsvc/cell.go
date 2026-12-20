package adminsvc

import (
	"context"
	"errors"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

// CellReader provides the storage reads used by the application admin server.
type CellReader interface {
	cellstate.Storage
	urdrv1connect.CellInspectServiceClient
	ReadStreamPage(context.Context, *v.ReadStreamPageRequest) (*v.ReadStreamPageResponse, error)
}

// Follow sends events after a watch's initial cursor.
type Follow func(context.Context, func(store.Record, string) error) error

// CellApp supplies the application's decoder, progress and operator watch.
type CellApp interface {
	Reader
	Decode(*v.ClusterRecord) (store.Record, error)
	CellStatus(context.Context) (*v.GetStatusResponse, error)
	OpenWatch(context.Context, *v.WatchEventsRequest) ([]store.Record, string, Follow, error)
}

// NewCell serves the app's exposed streams and reactor controls on a cell.
func NewCell(app CellApp, cell CellReader) *Service {
	s := New(nil, nil)
	s.app = app
	s.cell = cell
	s.connected = app
	return s
}

func (s *Service) activity(ctx context.Context, start time.Time, bucket time.Duration) (store.Activity, error) {
	if s.cell == nil {
		return s.store.Activity(ctx, start, bucket, ActivityLimit)
	}
	raw, err := s.cell.ReadActivity(ctx, v.ReadActivityRequest_builder{SinceMicros: start.UnixMicro(), BucketNanos: int64(bucket), Limit: ActivityLimit}.Build())
	if err != nil {
		return store.Activity{}, err
	}
	a := store.Activity{TotalEvents: raw.GetTotalEvents(), Partial: raw.GetPartial()}
	for _, c := range raw.GetCounts() {
		a.Counts = append(a.Counts, store.ActivityCount{Bucket: int(c.GetBucket()), StreamType: c.GetStreamType(), Event: c.GetEvent(), Count: int(c.GetCount())})
	}
	return a, nil
}

func (s *Service) readCellEvent(ctx context.Context, req *v.GetEventRequest) (*v.GetEventResponse, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	raw, err := s.cell.ReadEvent(ctx, v.ReadEventRequest_builder{Position: req.GetEventKey()}.Build())
	if err != nil {
		return nil, err
	}
	rec, err := s.connected.Decode(raw.GetRecord())
	if err != nil {
		return nil, err
	}
	if !reader.Readable(rec.Stream.Type) {
		return nil, connect.NewError(connect.CodeNotFound, "event is not readable")
	}
	event, err := reader.Event(rec)
	if err != nil {
		return nil, engine.Failure(err)
	}
	return v.GetEventResponse_builder{Event: event}.Build(), nil
}

func (s *Service) readCellStream(ctx context.Context, reader Events, req *v.ReadStreamRequest, limit int) (*v.ReadStreamResponse, error) {
	out := v.ReadStreamResponse_builder{}
	after, before := req.GetAfter(), req.GetBefore()
	if req.GetNewest() {
		after = 0
	}
	for len(out.Events) < limit {
		page, err := s.cell.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: req.GetStreamType(), StreamId: req.GetStreamId(), AfterVersion: after, BeforeVersion: before, Reverse: req.GetNewest(), Limit: uint32(limit - len(out.Events))}.Build())
		if err != nil {
			return nil, err
		}
		for _, raw := range page.GetRecords() {
			if raw.GetStreamType() != req.GetStreamType() || raw.GetStreamId() != req.GetStreamId() {
				return nil, connect.NewError(connect.CodeDataLoss, "wrong stream in history")
			}
			if req.GetNewest() {
				if raw.GetVersion() <= req.GetAfter() {
					return out.Build(), nil
				}
				before = raw.GetVersion()
			} else {
				after = raw.GetVersion()
			}
			rec, err := s.connected.Decode(raw)
			if err != nil {
				return nil, err
			}
			event, err := reader.Event(rec)
			if err != nil {
				return nil, engine.Failure(err)
			}
			out.Events = append(out.Events, event)
		}
		if !page.GetMore() || len(page.GetRecords()) == 0 {
			break
		}
	}
	return out.Build(), nil
}

func (s *Service) openWatch(ctx context.Context, req *v.WatchEventsRequest) ([]store.Record, string, Follow, error) {
	if s.cell != nil {
		return s.connected.OpenWatch(ctx, req)
	}
	source, err := s.store.Source(ctx)
	if err != nil {
		return nil, "", nil, engine.Failure(err)
	}
	var start logcursor.Cursor
	var latest []store.Record
	if req.GetCursor() != "" {
		local, err := store.LocalPosition(source, req.GetCursor())
		if err != nil {
			return nil, "", nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
		}
		start, err = logcursor.Decode(local)
		if err != nil {
			return nil, "", nil, connect.NewError(connect.CodeInvalidArgument, "invalid cursor").WithCause(err)
		}
		if _, _, err := s.store.ReadAfter(ctx, start, nil, 0); errors.Is(err, store.ErrUnknownPosition) {
			return nil, "", nil, connect.NewError(connect.CodeInvalidArgument, "cursor is ahead of the event store")
		} else if err != nil {
			return nil, "", nil, engine.Failure(err)
		}
	} else {
		latest, start, err = s.store.ReadLatest(ctx, int(req.GetLatest()))
		if err != nil {
			return nil, "", nil, engine.Failure(err)
		}
	}
	follow := func(ctx context.Context, send func(store.Record, string) error) error {
		return s.embedded.Tail(ctx, start, func(r store.Record, cur logcursor.Cursor) error {
			return send(r, store.ScopePosition(source, cur.Encode()))
		})
	}
	return latest, store.ScopePosition(source, start.Encode()), follow, nil
}

// Message encodes a durable status snapshot for the admin service.
func (s Status) Message() *v.GetStatusResponse {
	return v.GetStatusResponse_builder{Reactors: progressMessages(s.Reactors), Overdue: uint32(s.Overdue)}.Build()
}

// ReadCellStatus checks due work on both sides of a checkpoint read so
// settling cannot miss a timer that completed and appended new work.
func ReadCellStatus(ctx context.Context, c cellstate.Storage, progress func() ([]Progress, error)) (Status, error) {
	before, err := countShards(c.Shards(), func(j int) (int, error) { return cellstate.Overdue(ctx, c, j, time.Now()) })
	if err != nil {
		return Status{}, err
	}
	ps, err := progress()
	if err != nil {
		return Status{}, err
	}
	for i := range ps {
		p := &ps[i]
		p.Skipped, err = countShards(c.Shards(), func(j int) (int, error) {
			n := 0
			err := cellstate.Walk(ctx, c, j, cellstate.SkipKey(p.Name, ""), func(e *v.StateEntry) error {
				var sk cellstate.SkipRecord
				if err := cellstate.Decode(e, &sk); err != nil {
					return err
				}
				if !sk.Retried {
					n++
				}
				return nil
			})
			return n, err
		})
		if err != nil {
			return Status{}, err
		}
		if p.Paused {
			continue
		}
		f, _, _, err := cellstate.FailureAt(ctx, c, p.Name, "")
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			continue
		}
		if err != nil {
			return Status{}, err
		}
		p.Failing = f.Position
		p.Failure = store.Failure{Name: p.Name, Error: f.Error, Since: f.Since, UpdatedAt: f.UpdatedAt, Stopped: true}
	}
	after, err := countShards(c.Shards(), func(j int) (int, error) { return cellstate.Overdue(ctx, c, j, time.Now()) })
	if err != nil {
		return Status{}, err
	}
	return Status{Reactors: ps, Overdue: max(before, after)}, nil
}

func countShards(shards int, count func(int) (int, error)) (int, error) {
	var wg sync.WaitGroup
	n := min(shards, 8)
	counts, errs := make([]int, n), make([]error, n)
	for i := range n {
		wg.Go(func() {
			for j := i; j < shards; j += n {
				x, err := count(j)
				if err != nil {
					errs[i] = err
					return
				}
				counts[i] += x
			}
		})
	}
	wg.Wait()
	total := 0
	for i, err := range errs {
		if err != nil {
			return 0, err
		}
		total += counts[i]
	}
	return total, nil
}
