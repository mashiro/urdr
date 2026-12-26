package cellstate

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// OutstandingPrefix indexes only unresolved sends. The summary contains no
// command payload. The decision and its request remain under EffectPrefix.
const OutstandingPrefix = "outstanding/"

type outstanding struct {
	Subscriber, ProcessingID, Name, Position, Destination, Procedure string
	Attempt                                                          uint64
	At                                                               time.Time
}

// Outstanding returns the index change to commit with the attempt.
// A nil entry removes the key when the decision becomes final.
func Outstanding(name string, r *v.EffectRecord) (string, *v.StateEntry) {
	s := r.GetSend()
	key := SendMarker(s)
	if r.HasDecision() {
		return key, nil
	}
	value := outstanding{Subscriber: name, ProcessingID: s.GetProcessingId(), Name: s.GetName(), Position: s.GetPosition(), Destination: s.GetDestination(), Procedure: s.GetProcedure(), Attempt: r.GetAttempt(), At: time.Now().UTC()}
	return key, v.StateEntry_builder{Key: key, Version: r.GetAttempt(), Value: Put(key, value, Any).GetValue()}.Build()
}

// SendPosition returns the position of the event of an unresolved send.
func SendPosition(e *v.StateEntry) (string, error) {
	var row outstanding
	err := Decode(e, &row)
	return row.Position, err
}

// UndecidedSends returns the sends of the subscriber for one event that have no
// decision. It reads the index of the shard, which has open sends only.
func UndecidedSends(ctx context.Context, c Storage, j int, name, position string) ([]*v.EffectSend, error) {
	var keys []string
	for after := ""; ; {
		entries, err := Scan(ctx, c, j, OutstandingPrefix, after, scanSize)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var row outstanding
			if err := Decode(e, &row); err != nil {
				return nil, err
			}
			if row.Subscriber == name && row.Position == position {
				keys = append(keys, EffectPrefix+strings.TrimPrefix(e.GetKey(), OutstandingPrefix))
			}
			after = e.GetKey()
		}
		if len(entries) < scanSize {
			break
		}
	}
	var sends []*v.EffectSend
	for page := range slices.Chunk(keys, scanSize) {
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: page}.Build())
		if err != nil {
			return nil, err
		}
		if len(res.GetEntries()) != len(page) {
			return nil, damagedEffects()
		}
		for i, e := range res.GetEntries() {
			record, err := ReadEffect(e)
			if err != nil {
				return nil, err
			}
			if record == nil || e.GetKey() != page[i] {
				return nil, damagedEffects()
			}
			if !record.HasDecision() {
				sends = append(sends, record.GetSend())
			}
		}
	}
	return sends, nil
}

// PendingSends reads at most one page per shard. A cursor resumes after a
// key even if the decision was recorded in the meantime.
func PendingSends(ctx context.Context, c Storage, r *v.ListPendingSendsRequest) (*v.ListPendingSendsResponse, error) {
	limit := int(r.GetLimit())
	if limit == 0 {
		limit = 50
	}
	if limit > 100 || limit < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "request at most 100 pending sends")
	}
	shard, after := 0, ""
	if cursor := r.GetCursor(); cursor != "" {
		epoch, rest, _ := strings.Cut(cursor, "/")
		raw, id, _ := strings.Cut(rest, "/")
		n, err := strconv.Atoi(raw)
		if epoch != c.Epoch() || err != nil || n < 0 || n >= c.Shards() || strconv.Itoa(n) != raw || uuid.Validate(id) != nil || len(id) != 36 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid cursor for pending sends")
		}
		shard, after = n, OutstandingPrefix+id
	}
	out := v.ListPendingSendsResponse_builder{}
	var last string
	for ; shard < c.Shards(); shard++ {
		entries, err := Scan(ctx, c, shard, OutstandingPrefix, after, limit+1-len(out.Sends))
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if len(out.Sends) == limit {
				out.NextCursor = last
				return out.Build(), nil
			}
			var row outstanding
			if err := Decode(e, &row); err != nil {
				return nil, err
			}
			id, ok := strings.CutPrefix(e.GetKey(), OutstandingPrefix)
			if !ok || uuid.Validate(id) != nil || row.Attempt == 0 || row.Attempt != e.GetVersion() || row.Position == "" || row.At.IsZero() {
				return nil, damagedEffects()
			}
			out.Sends = append(out.Sends, v.PendingSend_builder{Key: id, Subscriber: row.Subscriber, ProcessingId: row.ProcessingID, Name: row.Name, Position: row.Position, Destination: row.Destination, Procedure: row.Procedure, Attempt: row.Attempt, AttemptedAt: timestamppb.New(row.At)}.Build())
			last = fmt.Sprintf("%s/%d/%s", c.Epoch(), shard, id)
		}
		after = ""
	}
	return out.Build(), nil
}
