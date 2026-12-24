package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/mashiro/urdr/internal/cellatomic"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellinspect"
	"github.com/mashiro/urdr/store"
)

func (c *cell) ReadEvent(ctx context.Context, r *v.ReadEventRequest) (*v.ReadEventResponse, error) {
	k, err := c.eventKey(r.GetPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	rec, err := c.db.Event(ctx, k)
	if errors.Is(err, store.ErrUnknownPosition) {
		return nil, connect.NewError(connect.CodeNotFound, "no event at position")
	}
	if err != nil {
		return nil, storageError(err)
	}
	return v.ReadEventResponse_builder{Record: c.clusterRecord(rec)}.Build(), nil
}

func (c *cell) ReadLatest(ctx context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if err := c.checkResume(ctx, r.GetResumePositions()); err != nil {
		return nil, err
	}
	if r.HasPage() {
		return cellinspect.Page(c.ReadReplay(ctx, r.GetPage()))
	}
	typ := r.GetStreamType()
	if typ != "" && !validName(typ) {
		return nil, invalidCellRequest()
	}
	records, heads, err := c.db.readLatest(ctx, int(r.GetLimit()), typ)
	if err != nil {
		return nil, storageError(err)
	}
	out := v.ReadLatestResponse_builder{}
	for _, rec := range records {
		out.Records = append(out.Records, c.clusterRecord(rec))
	}
	out.Records = cellatomic.Latest(out.Records)
	for j := range c.Shards() {
		if n := heads[j]; n > 0 {
			end := c.at(int16(j), n)
			out.Cuts = append(out.Cuts, v.ReplayCut_builder{Source: c.source, Shard: int32(j), EndPosition: end}.Build())
		}
	}
	return out.Build(), nil
}

func (c *cell) ListStreams(ctx context.Context, r *v.Inspection_ListStreamsRequest) (*v.Inspection_ListStreamsResponse, error) {
	if !validName(r.GetStreamType()) {
		return nil, invalidCellRequest()
	}
	limit := cellinspect.Filter(r)
	heads, err := c.db.Streams(ctx, store.StreamFilter{Type: r.GetStreamType(), Prefix: r.GetIdPrefix(), After: r.GetAfterId(), Limit: limit})
	if err != nil {
		return nil, storageError(err)
	}
	return cellinspect.Streams(heads, limit), nil
}

func (c *cell) ReadActivity(ctx context.Context, r *v.ReadActivityRequest) (*v.ReadActivityResponse, error) {
	if _, err := cellinspect.NewActivity(r); err != nil {
		return nil, err
	}
	a, err := c.db.Activity(ctx, time.UnixMicro(r.GetSinceMicros()), time.Duration(r.GetBucketNanos()), int(r.GetLimit()))
	if err != nil {
		return nil, storageError(err)
	}
	out := v.ReadActivityResponse_builder{TotalEvents: a.TotalEvents, Partial: a.Partial}
	for _, k := range a.Counts {
		out.Counts = append(out.Counts, v.ActivityCount_builder{Bucket: uint32(k.Bucket), StreamType: k.StreamType, Event: k.Event, Count: uint32(k.Count)}.Build())
	}
	return out.Build(), nil
}

// ReadAudit reports that this storage needs none.
func (c *cell) ReadAudit(ctx context.Context, _ *v.ReadAuditRequest) (*v.ReadAuditResponse, error) {
	if err := c.inEpoch(ctx); err != nil {
		return nil, err
	}
	return v.ReadAuditResponse_builder{Audit: v.AuditStatus_builder{State: v.AuditStatus_STATE_NOT_REQUIRED}.Build()}.Build(), nil
}
