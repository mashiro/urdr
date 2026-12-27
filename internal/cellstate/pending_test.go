package cellstate

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func pendingChange(pos string, attempt uint64, final bool) *v.RecordEffectResponse {
	record := v.EffectRecord_builder{Send: v.EffectSend_builder{Position: pos}.Build(), Attempt: attempt}.Build()
	if final {
		record.SetDecision(new(v.Decision))
	}
	return v.RecordEffectResponse_builder{Record: record}.Build()
}

func TestPendingEffectsCountSendsNotAttempts(t *testing.T) {
	var p PendingEffects
	event := v.ClusterRecord_builder{Position: "p", StreamType: "cart", StreamId: "a", Version: 1}.Build()
	for i, step := range []struct {
		attempt uint64
		final   bool
		open    uint64
	}{
		{1, false, 1}, {2, false, 1}, {1, false, 2}, {2, true, 1}, {1, true, 0},
	} {
		old := p["p"]
		next, err := p.After(event, pendingChange("p", step.attempt, step.final))
		if err != nil || next["p"].Sends != step.open || p["p"] != old {
			t.Fatal(i, err, next)
		}
		p = next
	}
	if len(p) != 0 {
		t.Fatal(p)
	}
	if _, err := p.After(event, pendingChange("p", 1, true)); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	event.SetStreamId(strings.Repeat("a", 512))
	for i := range 200 {
		pos := fmt.Sprint("pos", i)
		event.SetPosition(pos)
		next, err := p.After(event, pendingChange(pos, 1, false))
		if connect.CodeOf(err) == connect.CodeResourceExhausted {
			for held := range p {
				event.SetPosition(held)
				if _, err := p.After(event, pendingChange(held, 1, true)); err != nil {
					t.Fatal(err)
				}
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		p = next
	}
	t.Fatal("index grew past its limit")
}

func TestPendingEffectCannotMoveTheParkPastItself(t *testing.T) {
	ref := store.StreamRef{Type: "cart", ID: "a"}
	s := Settlement{Effects: PendingEffects{"2": {Stream: ref, Version: 2, Sends: 1}},
		CatchUps: []CatchUp{{Stream: ref, From: 1, Through: 3}}, Read: func(pos string) (*v.ClusterRecord, error) {
			return v.ClusterRecord_builder{StreamType: ref.Type, StreamId: ref.ID, Version: uint64(pos[0] - '0')}.Build(), nil
		}}
	for _, test := range []struct {
		through, park string
		allow         bool
	}{
		{"1", "", true}, {"2", "", false}, {"", "2", true}, {"", "1", true}, {"", "3", false}, {"1", "3", false},
	} {
		s.Request = v.AckRequest_builder{ThroughPosition: test.through}.Build()
		if test.park != "" {
			s.Request.SetPark([]*v.ParkedEvent{v.ParkedEvent_builder{Position: test.park}.Build()})
		}
		if err := s.checkEffects(); (err == nil) != test.allow {
			t.Errorf("through %q, park %q: %v", test.through, test.park, err)
		}
	}
}
