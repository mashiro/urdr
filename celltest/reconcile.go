package celltest

import (
	"cmp"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// sending is one tracked send of an Action whose outcome nobody recorded.
type sending struct {
	name, contract, processingID, grant string
	send                                *v.EffectSend
	// attempt is the last one, if it is not the first.
	attempt uint64
}

func startSending(t *testing.T, c urdr.Cell, name, processingID string) *sending {
	t.Helper()
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: processingID}.Build(),
	}}.Build()
	sub, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return &sending{name: name, contract: sub.GetContractId(), processingID: processingID}
}

// begin takes the event and starts its send. The answer gets lost.
func (s *sending) begin(t *testing.T, c urdr.Cell, position string) {
	t.Helper()
	d := s.pull(t, c)
	if len(d.GetGrant().GetRecords()) != 1 {
		t.Fatalf("%s got %v", s.name, d)
	}
	s.grant = d.GetGrant().GetGrantId()
	r := effectRequestOf(s.name, s.grant, position, c.Epoch(), s.processingID)
	if out, err := c.RecordEffect(t.Context(), r); err != nil || !out.GetStarted() {
		t.Fatalf("the first attempt of %s: %v, %v", s.name, out, err)
	}
	s.send = r.GetSend()
}

func (s *sending) pull(t *testing.T, c urdr.Cell) *v.PullDeliveryResponse {
	t.Helper()
	d, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: s.name, ContractId: s.contract}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func (s *sending) decided(outcome v.Decision_Outcome) *v.Decision {
	fixed := s.send.GetResend()
	return v.Decision_builder{Source: fixed.GetSource(), Epoch: fixed.GetEpoch(), Operation: fixed.GetOperation(), CommandId: fixed.GetCommandId(), InputDigest: fixed.GetInputDigest(), Outcome: outcome}.Build()
}

// evidence is a complete request of an operator for the pause of now.
func (s *sending) evidence(t *testing.T, c urdr.Cell) *v.ReconcileEffectRequest {
	t.Helper()
	control, err := c.GetState(t.Context(), v.GetStateRequest_builder{Subscriber: s.name}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return v.ReconcileEffectRequest_builder{Subscriber: s.name, SourceEpoch: c.Epoch(), Generation: control.GetGeneration(), Send: proto.CloneOf(s.send), Attempt: 1, Decision: s.decided(v.Decision_OUTCOME_ACCEPTED), Actor: "ops"}.Build()
}

// finish lets the owner read the recorded decision on redelivery. It sends
// nothing more and acknowledges the event itself.
func (s *sending) finish(t *testing.T, c urdr.Cell, want *v.Decision) {
	t.Helper()
	d := s.pull(t, c)
	if len(d.GetGrant().GetRecords()) != 1 {
		t.Fatalf("%s got %v after it was resumed, want the event again", s.name, d)
	}
	id := d.GetGrant().GetGrantId()
	out, err := c.RecordEffect(t.Context(), v.RecordEffectRequest_builder{Subscriber: s.name, GrantId: id, SourceEpoch: c.Epoch(), Send: s.send}.Build())
	if err != nil || out.GetStarted() || out.GetRecord().GetAttempt() != cmp.Or(s.attempt, 1) || !proto.Equal(out.GetRecord().GetDecision(), want) {
		t.Fatalf("the owner read %v, %v, want the recorded decision", out, err)
	}
	if _, err := c.Ack(t.Context(), v.AckRequest_builder{Subscriber: s.name, GrantId: id}.Build()); err != nil {
		t.Fatal(err)
	}
}

func (s *sending) pause(t *testing.T, c urdr.Cell, paused bool) {
	t.Helper()
	if _, err := c.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: s.name, Paused: paused, Actor: "ops"}.Build()); err != nil {
		t.Fatal(err)
	}
}

// openSends returns the attempts of the unresolved sends by subscriber.
func openSends(t *testing.T, c urdr.Cell) map[string]uint64 {
	t.Helper()
	page, err := cellstate.PendingSends(t.Context(), c, &v.ListPendingSendsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for _, s := range page.GetSends() {
		out[s.GetSubscriber()] = s.GetAttempt()
	}
	return out
}

// checkReconciled records what the destination of a send decided while its
// Action is paused, and nothing else.
func checkReconciled(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "events", 1)
	id := p.streams[0]
	other := startSending(t, c, "receipts", "receipt")
	s := startSending(t, c, "payments", "send")
	p.add(id, 1)
	s.begin(t, c, p.at[id][0])
	other.begin(t, c, p.at[id][0])
	refuse := func(what string, want connect.Code, change func(*v.ReconcileEffectRequest)) {
		t.Helper()
		r := s.evidence(t, c)
		if change != nil {
			change(r)
		}
		_, err := c.ReconcileEffect(ctx, r)
		wantCode(t, what, err, want)
	}

	refuse("a running Action", connect.CodeFailedPrecondition, nil)
	s.pause(t, c, true)
	// Its handler may still be waiting for the destination.
	refuse("a paused Action with a grant", connect.CodeFailedPrecondition, nil)
	if _, err := c.ReleaseGrant(ctx, v.ReleaseGrantRequest_builder{Subscriber: s.name, GrantId: s.grant}.Build()); err != nil {
		t.Fatal(err)
	}
	old := s.evidence(t, c)
	s.pause(t, c, false)
	refuse("a running Action without a grant", connect.CodeFailedPrecondition, nil)
	s.pause(t, c, true)
	_, err := c.ReconcileEffect(ctx, old)
	wantCode(t, "evidence from an earlier pause", err, connect.CodeAborted)

	refuse("no decision", connect.CodeInvalidArgument, func(r *v.ReconcileEffectRequest) { r.ClearDecision() })
	refuse("no attempt", connect.CodeInvalidArgument, func(r *v.ReconcileEffectRequest) { r.SetAttempt(0) })
	refuse("a decision about another command", connect.CodeInvalidArgument, func(r *v.ReconcileEffectRequest) { r.GetDecision().SetInputDigest(make([]byte, 31)) })
	refuse("a later attempt", connect.CodeAborted, func(r *v.ReconcileEffectRequest) { r.SetAttempt(2) })
	refuse("another request", connect.CodeFailedPrecondition, func(r *v.ReconcileEffectRequest) { r.GetSend().SetRequest([]byte("other")) })
	refuse("another destination", connect.CodeFailedPrecondition, func(r *v.ReconcileEffectRequest) { r.GetSend().SetDestination("elsewhere") })
	refuse("a send without a record", connect.CodeNotFound, func(r *v.ReconcileEffectRequest) {
		missing := effectRequestOf(s.name, "-", s.send.GetPosition(), c.Epoch(), "other").GetSend()
		r.SetSend(missing)
		r.SetDecision((&sending{send: missing}).decided(v.Decision_OUTCOME_ACCEPTED))
	})
	// The other Action waits for its own send at the same position.
	other.pause(t, c, true)
	if _, err := c.ReleaseGrant(ctx, v.ReleaseGrantRequest_builder{Subscriber: other.name, GrantId: other.grant}.Build()); err != nil {
		t.Fatal(err)
	}
	refuse("another Action", connect.CodeFailedPrecondition, func(r *v.ReconcileEffectRequest) {
		r.SetSubscriber(other.name)
		r.SetGeneration(other.evidence(t, c).GetGeneration())
	})
	if open := openSends(t, c); len(open) != 2 || open[s.name] != 1 || open[other.name] != 1 {
		t.Fatalf("open sends after the refusals: %v", open)
	}

	accepted := s.evidence(t, c)
	type reply struct {
		out *v.ReconcileEffectResponse
		err error
	}
	replies := make(chan reply, 2)
	for range 2 {
		r := proto.CloneOf(accepted)
		go func() { out, err := c.ReconcileEffect(ctx, r); replies <- reply{out, err} }()
	}
	for range 2 {
		got := <-replies
		if rec := got.out.GetRecord(); got.err != nil || rec.GetAttempt() != 1 || !proto.Equal(rec.GetDecision(), accepted.GetDecision()) || !proto.Equal(rec, recordOf(t, c, s.send)) || !proto.Equal(rec.GetSend(), withoutRequest(s.send)) {
			t.Fatalf("reconciled %v, %v", got.out, got.err)
		}
	}
	contradiction := func(when string) {
		t.Helper()
		refuse("another decision "+when, connect.CodeFailedPrecondition, func(r *v.ReconcileEffectRequest) { r.SetDecision(s.decided(v.Decision_OUTCOME_REJECTED)) })
	}
	contradiction("while paused")
	if open := openSends(t, c); len(open) != 1 || open[other.name] != 1 {
		t.Fatalf("open sends after the reconciliation: %v, want only that of %s", open, other.name)
	}
	progress, err := c.SubscriberProgress(ctx, []string{s.name})
	if err != nil || progress[0].Behind == 0 || !progress[0].Paused {
		t.Fatalf("progress %+v, %v, want the event unacknowledged and the Action paused", progress, err)
	}
	log, _, err := cellstate.Requests(ctx, c, cellstate.RequestFilter{Name: s.name})
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, r := range log {
		if r.Kind == cellstate.RequestReconcileSend {
			found++
			if r.Position != s.send.GetPosition() || r.Actor != "ops" || r.Evidence != s.send.GetResend().GetCommandId()+" accepted" {
				t.Errorf("logged %+v", r)
			}
		}
	}
	if found != 1 {
		t.Errorf("%d reconciliations logged, want 1", found)
	}

	s.pause(t, c, false)
	// A retry after a lost answer gets the same record.
	if out, err := c.ReconcileEffect(ctx, accepted); err != nil || !proto.Equal(out.GetRecord().GetDecision(), accepted.GetDecision()) {
		t.Fatalf("a late retry: %v, %v", out, err)
	}
	contradiction("while running")
	s.finish(t, c, accepted.GetDecision())
}

// checkRestoredSends resolves a send that a backup kept, after a restore.
func checkRestoredSends(t *testing.T, s Storage) {
	ctx := t.Context()
	w := restored{s, t}.open()
	open := startSending(t, w, "payments", "send")
	w.commit(writes{"a", 1})
	open.begin(t, w, w.records("a")[0].GetPosition())
	restore := s.Backup(t)
	r := restored{restore(), t}
	stale := r.open()
	r.restart()
	w = r.open()
	if open := openSends(t, w); open["payments"] != 1 {
		t.Fatalf("open sends after the restore: %v", open)
	}
	accepted := open.evidence(t, w)
	old := proto.CloneOf(accepted)
	old.SetSourceEpoch(stale.Epoch())
	_, err := stale.ReconcileEffect(ctx, old)
	wantRestored(t, "ReconcileEffect", err)
	out, err := w.ReconcileEffect(ctx, accepted)
	if err != nil || !proto.Equal(out.GetRecord().GetDecision(), accepted.GetDecision()) {
		t.Fatalf("reconciled %v, %v", out, err)
	}
	if open := openSends(t, w); len(open) != 0 {
		t.Fatalf("open sends after the reconciliation: %v", open)
	}
	w.held(open.name)
	w.resume(open.name)
	open.finish(t, w, accepted.GetDecision())
}
