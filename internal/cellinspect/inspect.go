// Package cellinspect implements the limits and results of operator reads.
package cellinspect

import (
	"cmp"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Filter bounds the result and reads one extra stream for pagination.
func Filter(r *v.Inspection_ListStreamsRequest) int { return int(cmp.Or(r.GetLimit(), 100)) + 1 }

// Streams returns the last visible ID only if there is another page.
func Streams(heads []*v.StreamSummary, limit int) *v.Inspection_ListStreamsResponse {
	var next string
	if len(heads) >= limit {
		heads = heads[:limit-1]
		next = heads[len(heads)-1].GetStreamId()
	}
	return v.Inspection_ListStreamsResponse_builder{Streams: heads, NextId: next}.Build()
}

// Head summarizes the last event in a nonempty stream.
func Head(rec *v.ClusterRecord) *v.StreamSummary {
	return v.StreamSummary_builder{StreamType: rec.GetStreamType(), StreamId: rec.GetStreamId(), Version: rec.GetVersion(), UpdatedAt: timestamppb.New(time.UnixMicro(rec.GetRecordedMicros()))}.Build()
}

// Page wraps a forward read for an operator following a captured cut.
func Page(p *v.ReadReplayResponse, err error) (*v.ReadLatestResponse, error) {
	if err != nil {
		return nil, err
	}
	return v.ReadLatestResponse_builder{Page: p}.Build(), nil
}

// Activity holds the latest matching counts, without retaining event data.
type Activity struct {
	since     time.Time
	width     time.Duration
	remaining uint32
	counts    map[group]uint32
	partial   bool
}
type group struct {
	bucket     uint32
	typ, event string
}

// NewActivity validates a bounded window for an activity query.
func NewActivity(r *v.ReadActivityRequest) (*Activity, error) {
	if r.GetBucketNanos() <= 0 || r.GetLimit() > 100000 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid activity window")
	}
	return &Activity{since: time.UnixMicro(r.GetSinceMicros()), width: time.Duration(r.GetBucketNanos()), remaining: r.GetLimit(), counts: make(map[group]uint32)}, nil
}

// Add counts a record in reverse log order. False means the next matching
// event established that the response is partial.
func (a *Activity) Add(rec *v.ClusterRecord) bool {
	t := time.UnixMicro(rec.GetRecordedMicros())
	if t.Before(a.since) {
		return true
	}
	if a.remaining == 0 {
		a.partial = true
		return false
	}
	a.remaining--
	a.counts[group{uint32(t.Sub(a.since) / a.width), rec.GetStreamType(), rec.GetEvent().GetEventCase()}]++
	return true
}

// Result combines the window with the cumulative shard counters.
func (a *Activity) Result(total uint64) *v.ReadActivityResponse {
	var counts []*v.ActivityCount
	for k, n := range a.counts {
		counts = append(counts, v.ActivityCount_builder{Bucket: k.bucket, StreamType: k.typ, Event: k.event, Count: n}.Build())
	}
	return v.ReadActivityResponse_builder{TotalEvents: total, Partial: a.partial, Counts: counts}.Build()
}
