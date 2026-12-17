//go:build denseprofile

package main

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

type readyValue struct {
	fdb.FutureByteSlice
	raw             []byte
	pending, failed bool
}

func (v readyValue) IsReady() bool { return !v.pending }
func (v readyValue) Get() ([]byte, error) {
	if v.pending {
		panic("waited")
	}
	if v.failed {
		return nil, errors.New("failed")
	}
	return v.raw, nil
}

func TestSubscriberSpare(t *testing.T) {
	now := time.Now().UTC()
	counter := readyValue{raw: binary.BigEndian.AppendUint64(nil, 2)}
	active := grant{Source: "s", Subscriber: "n", Shard: 2, Generation: 1, Nonce: "a", End: 1, Expires: now.Add(-skew)}
	g := gateway{source: "s"}
	for _, tt := range []struct {
		tail, value   readyValue
		delta         time.Duration
		want, unknown int
	}{
		{counter, readyValue{}, 0, 2, 0},
		{counter, readyValue{raw: encode(lane{Generation: 1, Active: &active})}, 0, 2, 0},
		{counter, readyValue{raw: encode(lane{Generation: 1, Active: &active})}, -1, 1, 0},
		{counter, readyValue{raw: encode(lane{Generation: math.MaxUint64})}, 0, 1, 1},
		{counter, readyValue{raw: encode(lane{Generation: 1, Checkpoint: 3})}, 0, 1, 1},
		{readyValue{pending: true}, readyValue{}, 0, 1, 1},
		{counter, readyValue{failed: true}, 0, 1, 1},
		{readyValue{raw: []byte{1}}, readyValue{}, 0, 1, 1},
		{counter, readyValue{raw: []byte("{")}, 0, 1, 1},
	} {
		tails := []fdb.FutureByteSlice{nil, counter, tt.tail, counter}
		lanes := []fdb.FutureByteSlice{nil, readyValue{}, tt.value, readyValue{}}
		s := g.inspect(t.Context(), "n", now.Add(tt.delta), 0, 1, tails, lanes)
		if len(s.Other) != tt.want || s.Unknown != tt.unknown || s.Checked != 2 || s.Other[len(s.Other)-1] != 3 {
			t.Fatal(s)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if g.inspect(ctx, "n", now, 0, 0, make([]fdb.FutureByteSlice, 2), nil) != nil {
		t.Fatal("canceled")
	}
}

func TestSubscriberRetry(t *testing.T) {
	a, b := pair(t, 1)
	calls := 0
	a.spare = func(*spareSample) { calls++ }
	checkSelectedLaneConflict(t, a, b)
	if calls != 0 {
		t.Fatal("published losing attempt")
	}
}

func TestSubscriberUntracked(t *testing.T) {
	a, b := pair(t, 2)
	ctx := t.Context()
	for _, id := range []string{"A", "B"} {
		if _, err := a.CommitDecision(ctx, decision(id, "cmd", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	req := v.PullRequest_builder{Subscriber: "one"}.Build()
	first, err := b.Pull(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	j := a.shard(first.GetRecords()[0].GetStreamId())
	turn := new(atomic.Uint64)
	turn.Store(uint64(j))
	a.turns.Store("one", turn)
	var sample *spareSample
	a.spare = func(s *spareSample) { sample = s }
	race := &interleave{Transactor: a.db, beforeCommit: func() {
		if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "one", GrantId: first.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}}
	a.db = race
	next, err := a.Pull(ctx, req)
	if err != nil || race.attempts != 1 || sample == nil || sample.Checked != 1 || len(sample.Other) != 0 || sample.Position != next.GetRecords()[0].GetPosition() {
		t.Fatal(next, err, sample, race.attempts)
	}
}
