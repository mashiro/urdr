package cellstate

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// OutstandingPrefix indexes only unresolved sends. The summary contains no
// command payload. The record itself is under EffectPrefix.
const OutstandingPrefix = "outstanding/"

// SendMarker is the key under which the Cell indexes the unresolved send.
func SendMarker(s *v.EffectSend) string {
	return SendMarkers(s.GetPosition()) + s.GetResend().GetCommandId()
}

// SendMarkers is the prefix of the markers for the sends of one event.
func SendMarkers(position string) string { return OutstandingPrefix + Component(position) + "/" }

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

// ForgetSend removes an unresolved send whose event is gone or skipped, by its marker.
// Only then does the note that no command is decided for the effect
// (cellatomic.SentEffect) outlive the record. Nobody handles the event again, so
// nobody finds the one without the other.
func ForgetSend(e *v.StateEntry) ([]*v.StateChange, error) {
	id, ok := markedSend(strings.TrimPrefix(e.GetKey(), OutstandingPrefix))
	if !ok {
		return nil, damagedEffects()
	}
	return []*v.StateChange{Delete(e.GetKey(), Any), Delete(EffectPrefix+id, Any)}, nil
}

// GivenUp returns the keys to remove with the skip of an event, out of the markers of
// its sends: what the Cell has of those of the subscriber. Nobody sends them again or
// asks about them, and a record would keep its request for good.
func GivenUp(name string, markers []*v.StateEntry) ([]string, error) {
	var keys []string
	for _, e := range markers {
		var row outstanding
		if err := Decode(e, &row); err != nil {
			return nil, err
		}
		if row.Subscriber != name {
			continue
		}
		gone, err := ForgetSend(e)
		if err != nil {
			return nil, err
		}
		for _, c := range gone {
			keys = append(keys, c.GetKey())
		}
	}
	return keys, nil
}

// UndecidedSends returns the EffectKeys of the subscriber's sends for one event
// that have no decision.
func UndecidedSends(ctx context.Context, c Storage, j int, name, position string) ([]string, error) {
	prefix := SendMarkers(position)
	var keys []string
	for after := ""; ; {
		entries, err := Scan(ctx, c, j, prefix, after, scanSize)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var row outstanding
			if err := Decode(e, &row); err != nil {
				return nil, err
			}
			if row.Subscriber == name {
				keys = append(keys, EffectPrefix+strings.TrimPrefix(e.GetKey(), prefix))
			}
			after = e.GetKey()
		}
		if len(entries) < scanSize {
			return keys, nil
		}
	}
}

// markedSend returns the ID of the send that the rest of a SendMarker names.
func markedSend(rest string) (id string, ok bool) {
	event, id, ok := strings.Cut(rest, "/")
	return id, ok && event != "" && len(id) == 36 && uuid.Validate(id) == nil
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
		raw, marker, _ := strings.Cut(rest, "/")
		n, err := strconv.Atoi(raw)
		_, ok := markedSend(marker)
		if epoch != c.Epoch() || err != nil || n < 0 || n >= c.Shards() || strconv.Itoa(n) != raw || !ok {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid cursor for pending sends")
		}
		shard, after = n, OutstandingPrefix+marker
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
			marker := strings.TrimPrefix(e.GetKey(), OutstandingPrefix)
			id, ok := markedSend(marker)
			if !ok || row.Attempt == 0 || row.Attempt != e.GetVersion() || row.Position == "" || row.At.IsZero() {
				return nil, damagedEffects()
			}
			out.Sends = append(out.Sends, v.PendingSend_builder{Key: id, Subscriber: row.Subscriber, ProcessingId: row.ProcessingID, Name: row.Name, Position: row.Position, Destination: row.Destination, Procedure: row.Procedure, Attempt: row.Attempt, AttemptedAt: timestamppb.New(row.At)}.Build())
			last = fmt.Sprintf("%s/%d/%s", c.Epoch(), shard, marker)
		}
		after = ""
	}
	return out.Build(), nil
}
