package adminsvc

import (
	"context"
	"sync"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// CellReader provides the storage calls used by the application admin server.
type CellReader interface {
	cellstate.Storage
	PauseSubscriber(context.Context, *v.PauseSubscriberRequest) (*v.PauseSubscriberResponse, error)
	SetHandlerVersion(context.Context, *v.SetHandlerVersionRequest) (*v.SetHandlerVersionResponse, error)
	ReadFailure(context.Context, *v.ReadFailureRequest) (*v.ReadFailureResponse, error)
	ListParked(context.Context, *v.ListParkedRequest) (*v.ListParkedResponse, error)
	SkipFailure(context.Context, *v.SkipFailureRequest) (*v.SkipFailureResponse, error)
	ReadEvent(context.Context, *v.ReadEventRequest) (*v.ReadEventResponse, error)
	ReadActivity(context.Context, *v.ReadActivityRequest) (*v.ReadActivityResponse, error)
	ListStreams(context.Context, *v.Inspection_ListStreamsRequest) (*v.Inspection_ListStreamsResponse, error)
	ReadStreamPage(context.Context, *v.ReadStreamPageRequest) (*v.ReadStreamPageResponse, error)
	LookupDecision(context.Context, *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error)
	LookupAtomic(context.Context, *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error)
}

// Follow sends events after a watch's initial cursor.
type Follow func(context.Context, func(store.Record, string) error) error

// CellApp supplies the application's decoder, progress and operator watch.
type CellApp interface {
	Reader
	CellStatus(context.Context) (*v.GetStatusResponse, error)
	OpenWatch(context.Context, *v.WatchEventsRequest) ([]store.Record, string, Follow, error)
}

// NewCell serves the app's exposed streams and group controls on a cell.
func NewCell(app CellApp, cell CellReader) *Service {
	stopped, stop := context.WithCancel(context.Background())
	return &Service{app: app, cell: cell, stopped: stopped, stop: stop}
}

func (s *Service) activity(ctx context.Context, start time.Time, bucket time.Duration) (store.Activity, error) {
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
	raw, err := s.cell.ReadEvent(ctx, v.ReadEventRequest_builder{Position: req.GetPosition()}.Build())
	if err != nil {
		return nil, err
	}
	rec, err := celltail.Decode(raw.GetRecord())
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
			rec, err := celltail.Decode(raw)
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
	return s.app.OpenWatch(ctx, req)
}

// Message encodes a durable status snapshot for the admin service.
func (s Status) Message() *v.GetStatusResponse {
	return v.GetStatusResponse_builder{Reactors: progressMessages(s.Reactors), Overdue: uint32(s.Overdue), Audit: s.Audit, Operations: s.Operations, Ledgers: s.Ledgers}.Build()
}

// Halt marks a subscriber stopped by storage. A retrying handler failure
// must never mask a storage halt.
func (p *Progress) Halt(err error) {
	p.Failure = store.Failure{Name: p.Name, Stopped: true}
	if err != nil {
		p.Failure.Error = err.Error()
	}
}

// StatusCell is what ReadCellStatus reads.
type StatusCell interface {
	cellstate.Storage
	ReadFailure(context.Context, *v.ReadFailureRequest) (*v.ReadFailureResponse, error)
	OperationsCell
}

// ReadCellStatus checks due work on both sides of a checkpoint read so
// settling cannot miss a timer that completed and appended new work.
func ReadCellStatus(ctx context.Context, c StatusCell, ledgers *LedgerProbe, progress func() ([]Progress, error)) (Status, error) {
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
		if p.Paused || p.Failure.Stopped {
			continue
		}
		res, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: p.Name, ShardsOnly: p.Parked == 0}.Build())
		if err != nil {
			return Status{}, err
		}
		if !res.HasFailure() {
			continue
		}
		f := res.GetFailure()
		p.Failing = f.GetPosition()
		p.Failure = store.Failure{Name: p.Name, Error: f.GetError(), Since: time.UnixMicro(f.GetSinceMicros()).UTC(), UpdatedAt: time.UnixMicro(f.GetUpdatedMicros()).UTC()}
	}
	after, err := countShards(c.Shards(), func(j int) (int, error) { return cellstate.Overdue(ctx, c, j, time.Now()) })
	if err != nil {
		return Status{}, err
	}
	audit, err := c.ReadAudit(ctx, &v.ReadAuditRequest{})
	if err != nil {
		return Status{}, err
	}
	operations, err := Operations(ctx, c)
	if err != nil {
		return Status{}, err
	}
	names := make([]string, len(ps))
	for i, p := range ps {
		names[i] = p.Name
	}
	required, err := ledgers.Read(ctx, c, names)
	if err != nil {
		return Status{}, err
	}
	return Status{Reactors: ps, Overdue: max(before, after), Audit: audit.GetAudit(), Operations: operations, Ledgers: required}, nil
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
