package urdr_test

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fill"
	"github.com/mashiro/urdr/urdrtest"
)

// recordingCell keeps the commits that it gets and stores nothing.
type recordingCell struct {
	urdr.Cell
	decision *v.CommitDecisionRequest
	atomic   *v.CommitAtomicRequest
	ack      *v.AckRequest
}

func (c *recordingCell) CommitDecision(_ context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	c.decision = r
	return &v.CommitDecisionResponse{}, nil
}

func (c *recordingCell) CommitAtomic(_ context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	c.atomic = r
	return &v.CommitAtomicResponse{}, nil
}

func (c *recordingCell) Ack(_ context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	c.ack = r
	return &v.AckResponse{}, nil
}

// TestARequestCrossesHTTPWhole sends requests with every field. The client and
// the server change some on the way, and the Cell must get what was sent.
func TestARequestCrossesHTTPWhole(t *testing.T) {
	cell := &recordingCell{Cell: urdrtest.NewCluster()}
	remote := overHTTP(t, cell)
	for _, prepared := range []bool{false, true} {
		// These two fields carry IDs between the client and the server only.
		sent := func(d *v.CommitDecisionRequest) {
			d.SetPrepared(prepared)
			d.SetPreparedCommandId("")
		}
		decision := fill.Message(&v.CommitDecisionRequest{})
		sent(decision)
		before := proto.CloneOf(decision)
		if _, err := remote.CommitDecision(t.Context(), decision); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(cell.decision, before) || !proto.Equal(decision, before) {
			t.Errorf("prepared = %v: sent %v, the Cell got %v", prepared, before, cell.decision)
		}
		pair := fill.Message(&v.CommitAtomicRequest{})
		for i, d := range pair.GetDecisions() {
			sent(d)
			// Only the first decision has the command ID.
			if i > 0 {
				d.SetPrepared(false)
			}
		}
		all := proto.CloneOf(pair)
		if _, err := remote.CommitAtomic(t.Context(), pair); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(cell.atomic, all) || !proto.Equal(pair, all) {
			t.Errorf("prepared = %v: sent %v, the Cell got %v", prepared, all, cell.atomic)
		}
	}
	ack := fill.Message(&v.AckRequest{})
	ack.SetPrefixGrantId("")
	before := proto.CloneOf(ack)
	if _, err := remote.Ack(t.Context(), ack); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(cell.ack, before) || !proto.Equal(ack, before) {
		t.Errorf("sent %v, the Cell got %v", before, cell.ack)
	}
}
