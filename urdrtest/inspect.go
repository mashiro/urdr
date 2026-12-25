package urdrtest

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/mashiro/urdr/internal/cellatomic"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellinspect"
	"google.golang.org/protobuf/proto"
)

// ReadEvent reads one scoped position.
func (c *Cluster) ReadEvent(ctx context.Context, r *v.ReadEventRequest) (*v.ReadEventResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j, n, err := c.place(r.GetPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if n > uint64(len(c.logs[j])) || !c.readable(c.logs[j][n-1]) {
		return nil, connect.NewError(connect.CodeNotFound, "no event at position")
	}
	return v.ReadEventResponse_builder{Record: proto.CloneOf(c.logs[j][n-1])}.Build(), nil
}

// recent returns a chronological snapshot and the exact cuts it covers.
func (c *Cluster) recent(typ string) ([]*v.ClusterRecord, []*v.ReplayCut, error) {
	if err := c.lock(); err != nil {
		return nil, nil, err
	}
	defer c.mu.Unlock()
	var records []*v.ClusterRecord
	var cuts []*v.ReplayCut
	for j, log := range c.logs {
		if len(log) == 0 {
			continue
		}
		cuts = append(cuts, v.ReplayCut_builder{Source: c.source, Shard: int32(j), EndPosition: log[len(log)-1].GetPosition()}.Build())
		for _, rec := range log {
			if c.readable(rec) && (typ == "" || typ == rec.GetStreamType()) {
				records = append(records, rec)
			}
		}
	}
	slices.SortStableFunc(records, func(a, b *v.ClusterRecord) int { return cmp.Compare(a.GetRecordedMicros(), b.GetRecordedMicros()) })
	return records, cuts, nil
}

// ReadLatest captures the latest events or follows a previously captured cut.
func (c *Cluster) ReadLatest(ctx context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.checkResume(ctx, r.GetResumePositions()); err != nil {
		return nil, err
	}
	if r.HasPage() {
		return cellinspect.Page(c.ReadReplay(ctx, r.GetPage()))
	}
	if r.GetStreamType() != "" && !cellatomic.ValidName(r.GetStreamType()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream type")
	}
	records, cuts, err := c.recent(r.GetStreamType())
	if err != nil {
		return nil, err
	}
	records = cellatomic.Latest(records[max(0, len(records)-int(r.GetLimit())):])
	for i, rec := range records {
		records[i] = proto.CloneOf(rec)
	}
	return v.ReadLatestResponse_builder{Records: records, Cuts: cuts}.Build(), nil
}

// ListStreams reads stream heads in ID order.
func (c *Cluster) ListStreams(ctx context.Context, r *v.Inspection_ListStreamsRequest) (*v.Inspection_ListStreamsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cellatomic.ValidName(r.GetStreamType()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream type")
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	var heads []*v.StreamSummary
	for ref, log := range c.streams {
		if ref.Type == r.GetStreamType() && strings.HasPrefix(ref.ID, r.GetIdPrefix()) && ref.ID > r.GetAfterId() && len(log) > 0 {
			heads = append(heads, cellinspect.Head(log[len(log)-1]))
		}
	}
	slices.SortFunc(heads, func(a, b *v.StreamSummary) int { return strings.Compare(a.GetStreamId(), b.GetStreamId()) })
	return cellinspect.Streams(heads, cellinspect.Filter(r)), nil
}

// ReadActivity counts events in the requested time buckets.
func (c *Cluster) ReadActivity(ctx context.Context, r *v.ReadActivityRequest) (*v.ReadActivityResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := cellinspect.NewActivity(r)
	if err != nil {
		return nil, err
	}
	records, _, err := c.recent("")
	if err != nil {
		return nil, err
	}
	if r.GetLimit() > 0 {
		for _, rec := range slices.Backward(records) {
			if !a.Add(rec) {
				break
			}
		}
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	var total uint64
	for _, log := range c.logs {
		total += uint64(len(log))
	}
	return a.Result(total), nil
}

// ReadAudit reports that this storage needs none.
func (c *Cluster) ReadAudit(ctx context.Context, _ *v.ReadAuditRequest) (*v.ReadAuditResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	return v.ReadAuditResponse_builder{Audit: v.AuditStatus_builder{State: v.AuditStatus_STATE_NOT_REQUIRED}.Build()}.Build(), nil
}
