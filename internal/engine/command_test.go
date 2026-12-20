package engine

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

func TestCommandAppendUsesPostDecisionVersions(t *testing.T) {
	t.Parallel()
	refs := []store.StreamRef{{Type: "cart", ID: "a"}, {Type: "cart", ID: "b"}}
	check := func(versions []uint64) {
		t.Helper()
		if len(versions) != 2 || versions[0] != 5 || versions[1] != 9 {
			t.Errorf("versions = %v, want [5 9]", versions)
		}
	}
	var inline []uint64
	c := Command[int]{Streams: refs, Key: "move"}
	c.BuildUniques = func(_ []store.StreamRef, after []uint64, _ [][]store.NewEvent) ([]store.UniqueOp, error) {
		inline = after
		return nil, nil
	}
	before := []uint64{3, 9}
	a, after, err := c.buildAppend(0, before, [][]store.NewEvent{{{}, {}}, nil}, 1)
	if err != nil {
		t.Fatal(err)
	}
	check(inline)
	check(after)
	if a.Writes[0].Expected != 3 || a.Writes[1].Expected != 9 || before[0] != 3 {
		t.Fatalf("writes = %+v, before = %v", a.Writes, before)
	}
	check([]uint64{a.Outcome.Streams[0].Version, a.Outcome.Streams[1].Version})
}

type rejectionStore struct {
	store.Store
	outcome store.Outcome
}

func (*rejectionStore) OutcomeRetention() time.Duration { return 0 }

func (s *rejectionStore) Reject(_ context.Context, o store.Outcome, _ []store.StreamVersion, _ time.Duration) error {
	s.outcome = o
	return nil
}

func TestRecordedRejection(t *testing.T) {
	t.Parallel()
	s := new(rejectionStore)
	c := Command[int]{Key: "key", Name: "create", Streams: []store.StreamRef{{Type: "task", ID: "1"}}}
	rejection := connect.NewError(connect.CodeInvalidArgument, "bad").
		WithDetail(&connect.ErrorDetail{Type: "A", Value: []byte{8, 1}}).
		WithDetail(&connect.ErrorDetail{Type: "B", Value: []byte{8, 2}})
	first, err := reject(t.Context(), &Engine{Store: s}, c, rejection)
	if err != rejection || first.Replayed {
		t.Fatalf("first rejection = %+v, %v", first, err)
	}
	// A stored google.rpc.Status with two unregistered detail types.
	const wire = "\x08\x03\x12\x03bad" +
		"\x1a\x1b\x0a\x15type.googleapis.com/A\x12\x02\x08\x01" +
		"\x1a\x1b\x0a\x15type.googleapis.com/B\x12\x02\x08\x02"
	if string(s.outcome.Rejection) != wire {
		t.Fatalf("stored rejection = %q", s.outcome.Rejection)
	}
	res, err := replay(t.Context(), c, s.outcome)
	var got *connect.Error
	if !res.Replayed || !slices.Equal(res.Streams, c.Streams) || !errors.As(err, &got) || got.Code() != rejection.Code() || got.Message() != rejection.Message() || !reflect.DeepEqual(got.Details(), rejection.Details()) {
		t.Fatalf("replay = %+v, %v", res, err)
	}
	s.outcome.Rejection = []byte{0xff}
	res, err = replay(t.Context(), c, s.outcome)
	if res.Replayed || !errors.As(err, &got) || got.Code() != connect.CodeInternal || got.Message() != "internal error" || !errors.Is(err, proto.Error) {
		t.Fatalf("corrupt replay = %+v, %v", res, err)
	}
}
