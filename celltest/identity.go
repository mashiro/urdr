package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// identityOf returns the source and epoch that the Cell reports.
func identityOf(t *testing.T, c urdr.Cell) *v.IdentityResponse {
	t.Helper()
	id, err := c.Identity(t.Context(), &v.IdentityRequest{})
	if err != nil || id.GetSource() == "" || id.GetEpoch() == "" {
		t.Fatal("identity", id, err)
	}
	return id
}

func wantReason(t *testing.T, err error, reason string) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !cellatomic.HasReason(err, reason) {
		t.Errorf("got %v, want FailedPrecondition with the reason %s", err, reason)
	}
}

// checkIdentity commits and looks up commands under a source and an epoch.
func checkIdentity(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := identityOf(t, c)
	if again := identityOf(t, c); again.GetSource() != id.GetSource() || again.GetEpoch() != id.GetEpoch() {
		t.Fatalf("the identity changed from %v to %v", id, again)
	}
	decision := func(stream, command, source, epoch string) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: command, Source: source, Epoch: epoch,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	}
	pair := func(command, source, epoch string) *v.CommitAtomicRequest {
		return v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("p", command, source, epoch), decision("q", command, source, epoch)}}.Build()
	}
	lookup := func(stream, command, source string) *v.LookupDecisionRequest {
		return v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: command, Source: source}.Build()
	}

	for _, other := range []struct{ name, source, epoch, reason string }{
		{"another source", "elsewhere", id.GetEpoch(), cellatomic.SourceMismatchReason},
		{"an ended epoch", id.GetSource(), "ended", cellatomic.EpochEndedReason},
	} {
		t.Run(other.name, func(t *testing.T) {
			_, err := c.CommitDecision(ctx, decision("a", "early", other.source, other.epoch))
			wantReason(t, err, other.reason)
			_, err = c.CommitAtomic(ctx, pair("early", other.source, other.epoch))
			wantReason(t, err, other.reason)
			if h, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build()); err != nil || h.GetThroughVersion() != 0 {
				t.Errorf("the refused command wrote: %v, %v", h, err)
			}
		})
	}

	_, err := c.LookupDecision(ctx, lookup("a", "early", "elsewhere"))
	wantReason(t, err, cellatomic.SourceMismatchReason)
	_, err = c.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: lookup("p", "early", "elsewhere"), SecondStreamType: "cart", SecondStreamId: "q"}.Build())
	wantReason(t, err, cellatomic.SourceMismatchReason)

	one, err := c.CommitDecision(ctx, decision("a", "k", id.GetSource(), id.GetEpoch()))
	if err != nil || one.GetEpoch() != id.GetEpoch() {
		t.Fatal("commit", one, err)
	}
	both, err := c.CommitAtomic(ctx, pair("k", id.GetSource(), id.GetEpoch()))
	if err != nil || both.GetEpoch() != id.GetEpoch() {
		t.Fatal("commit of a pair", both, err)
	}
	// An outcome says which epoch it is of. A commit of an ended epoch is refused
	// even then.
	found, err := c.LookupDecision(ctx, lookup("a", "k", id.GetSource()))
	if err != nil || !found.HasOutcome() || found.GetOutcome().GetEpoch() != id.GetEpoch() {
		t.Errorf("lookup: %v, %v", found, err)
	}
	atomic, err := c.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: lookup("p", "k", id.GetSource()), SecondStreamType: "cart", SecondStreamId: "q"}.Build())
	if err != nil || !atomic.HasOutcome() || atomic.GetOutcome().GetEpoch() != id.GetEpoch() {
		t.Errorf("lookup of the pair: %v, %v", atomic, err)
	}
	_, err = c.CommitDecision(ctx, decision("a", "k", id.GetSource(), "ended"))
	wantReason(t, err, cellatomic.EpochEndedReason)
	again, err := c.CommitDecision(ctx, decision("a", "k", "", ""))
	if err != nil || !again.GetReplayed() || again.GetEpoch() != id.GetEpoch() {
		t.Error("a replay without an identity", again, err)
	}
	mixed := pair("mixed", id.GetSource(), id.GetEpoch())
	mixed.GetDecisions()[1].SetEpoch("ended")
	if _, err := c.CommitAtomic(ctx, mixed); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a pair of two epochs: %v, want InvalidArgument", err)
	}
}
