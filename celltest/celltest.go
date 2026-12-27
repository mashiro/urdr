// Package celltest exercises the storage contract shared by Cell implementations.
package celltest

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// Run checks the Cell contract. For each subtest, open must return a fresh
// Cell and register any necessary cleanup on that test.
func Run(t *testing.T, open func(*testing.T) urdr.Cell) {
	t.Helper()
	t.Run("add-type", func(t *testing.T) { checkAddType(t, open(t)) })
	t.Run("basic", func(t *testing.T) { checkBasic(t, open(t)) })
	t.Run("keys", func(t *testing.T) { checkKeys(t, open(t)) })
	t.Run("delete-busy", func(t *testing.T) { checkDeleteBusy(t, open(t)) })
	t.Run("delete-race", func(t *testing.T) { cellDeleteRace(t, open(t)) })
	t.Run("delete-steps", func(t *testing.T) { cellDeleteSteps(t, open(t)) })
	t.Run("delete-subscribers", func(t *testing.T) { cellDeleteSubscribers(t, open(t)) })
	t.Run("delete", func(t *testing.T) { cellDelete(t, open(t)) })
	t.Run("delete-followed", func(t *testing.T) { checkFollowDeleted(t, open(t)) })
	t.Run("emission", func(t *testing.T) { runEmission(t, open) })
	t.Run("handover", func(t *testing.T) { runHandover(t, open) })
	t.Run("views", func(t *testing.T) { runViews(t, open) })
	t.Run("groups", func(t *testing.T) { checkGroups(t, open(t)) })
	t.Run("action-step", func(t *testing.T) { checkActionStep(t, open(t)) })
	t.Run("effects-required", func(t *testing.T) { checkActionSkip(t, open(t), true) })
	t.Run("effects", func(t *testing.T) { checkEffects(t, open(t)) })
	t.Run("effect-outcomes", func(t *testing.T) { checkEffectOutcomes(t, open(t)) })
	t.Run("effect-of-no-event", func(t *testing.T) { checkEffectOfNoEvent(t, open(t)) })
	t.Run("effect-without-mark", func(t *testing.T) { checkEffectWithoutMark(t, open(t)) })
	t.Run("effect-outcome-races", func(t *testing.T) { checkEffectOutcomeRaces(t, open(t)) })
	t.Run("effect-kinds", func(t *testing.T) { checkEffectKinds(t, open(t)) })
	t.Run("effect-kind-races", func(t *testing.T) { checkEffectKindRaces(t, open(t)) })
	t.Run("effects-reconciled", func(t *testing.T) { checkReconciled(t, open(t)) })
	t.Run("delivered", func(t *testing.T) { checkDelivered(t, open(t)) })
	t.Run("timers", func(t *testing.T) { checkTimers(t, open(t)) })
	t.Run("timer-races", func(t *testing.T) { checkTimerRaces(t, open(t)) })
	t.Run("timer-skips", func(t *testing.T) { checkTimerSkips(t, open(t)) })
	t.Run("timer-ledger", func(t *testing.T) { checkTimerLedger(t, open(t)) })
	t.Run("release", func(t *testing.T) { checkRelease(t, open(t)) })
	t.Run("group-lost-contract", func(t *testing.T) { checkGroupLostContract(t, open(t)) })
	t.Run("group-generation", func(t *testing.T) { checkGroupGeneration(t, open(t)) })
	t.Run("handler-version", func(t *testing.T) { checkHandlerVersion(t, open(t)) })
	t.Run("park", func(t *testing.T) { checkPark(t, open(t)) })
	t.Run("park-deleted", func(t *testing.T) { checkParkDeleted(t, open(t)) })
	t.Run("park-skipped", func(t *testing.T) { checkParkSkipped(t, open(t)) })
	t.Run("park-resumed", func(t *testing.T) { checkParkSkippedAfterResume(t, open(t)) })
	t.Run("park-turns", func(t *testing.T) { checkParkTurns(t, open(t)) })
	t.Run("park-behind", func(t *testing.T) { checkBlockedStays(t, open(t)) })
	t.Run("park-pair", func(t *testing.T) { checkParkedPair(t, open(t)) })
	t.Run("park-unread-step", func(t *testing.T) { checkParkUnreadStep(t, open(t)) })
	t.Run("park-later-release", func(t *testing.T) { checkParkLaterRelease(t, open(t)) })
	t.Run("park-later-room", func(t *testing.T) { checkParkLaterRoom(t, open(t)) })
	t.Run("park-many", func(t *testing.T) { checkParkMany(t, open(t)) })
	t.Run("park-gone", func(t *testing.T) { checkParkGone(t, open(t)) })
	t.Run("park-streams", func(t *testing.T) { checkParkStreams(t, open(t)) })
	t.Run("park-random", func(t *testing.T) {
		c := open(t)
		for seed := range uint64(12) {
			CheckRandomParking(t, c, seed, false)
		}
	})
	t.Run("outstanding", func(t *testing.T) { checkOutstanding(t, open(t)) })
	t.Run("audit", func(t *testing.T) { checkAudit(t, open(t)) })
	t.Run("requests", func(t *testing.T) { checkRequests(t, open(t)) })
	t.Run("skip-gives-up", func(t *testing.T) { checkGiveUp(t, open(t)) })
	t.Run("skips-ahead", func(t *testing.T) { checkSkipsAhead(t, open(t)) })
	t.Run("skips-deleted", func(t *testing.T) { checkSkipsDeleted(t, open(t)) })
	t.Run("start-by-pull", func(t *testing.T) { checkStartByPull(t, open(t)) })
	t.Run("start-from-now", func(t *testing.T) { checkStartFromNow(t, open(t)) })
	t.Run("start-from", func(t *testing.T) { checkStartFrom(t, open(t)) })
	t.Run("identity", func(t *testing.T) { checkIdentity(t, open(t)) })
	t.Run("many-claims", func(t *testing.T) { cellManyClaims(t, open(t)) })
	t.Run("atomic-limits", func(t *testing.T) { cellClaimLimits(t, open(t)) })
	t.Run("atomic-order", func(t *testing.T) { CheckAtomicOrder(t, open(t)) })
	t.Run("atomic-claims", func(t *testing.T) { cellClaims(t, open(t)) })
	t.Run("atomic", func(t *testing.T) { cellAtomic(t, open(t)) })
	t.Run("pair-limits", func(t *testing.T) { checkPairLimits(t, open(t)) })
	t.Run("token-ranges", func(t *testing.T) { checkTokenRanges(t, open(t)) })
	t.Run("token-forged", func(t *testing.T) { checkTokenForged(t, open(t), open(t)) })
	t.Run("token-start", func(t *testing.T) { checkTokenStart(t, open(t)) })
	t.Run("token-parked", func(t *testing.T) { checkTokenParked(t, open(t)) })
	t.Run("token-inherited", func(t *testing.T) { checkTokenInherited(t, open(t)) })
	t.Run("erased-decision", func(t *testing.T) { checkErasedDecision(t, open(t)) })
	t.Run("token-deleted", func(t *testing.T) { checkTokenDeleted(t, open(t)) })
	t.Run("wide", func(t *testing.T) { CheckWidePages(t, open(t)) })
}

func checkBasic(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	// Parse refuses a Cell that is beyond the limits of a position.
	if log, err := logposition.Parse(c.PositionInfo()); err != nil || log.Shards() != c.Shards() {
		t.Fatalf("the Cell has %d shards and describes them as %v, %v", c.Shards(), c.PositionInfo(), err)
	}
	t.Run("limits", func(t *testing.T) { checkLimits(t, c) })
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	req := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev, ev}}.Build()
	out, err := c.CommitDecision(ctx, req)
	if err != nil || out.GetVersion() != 2 || out.GetToken() == "" {
		t.Fatal(out, err)
	}
	again, err := c.CommitDecision(ctx, req)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	lookup, err := c.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k"}.Build())
	if err != nil || lookup.GetOutcome().GetToken() != out.GetToken() {
		t.Fatal(lookup, err)
	}
	req.SetPayload([]byte{1})
	if _, err = c.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("conflicting payload", err)
	}
	req.SetCommandId("another")
	if _, err = c.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("stale head", err)
	}
	h, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build())
	if err != nil || len(h.GetRecords()) != 2 || h.GetThroughVersion() != 2 {
		t.Fatal(h, err)
	}
	missing := v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a", ThroughVersion: 3, AfterVersion: 3}.Build()
	if _, err := c.ReadHistory(ctx, missing); connect.CodeOf(err) != connect.CodeOutOfRange {
		t.Fatal("version beyond head", err)
	}
	p, q := h.GetRecords()[0].GetPosition(), h.GetRecords()[1].GetPosition()
	if end := tokens.End(t, out.GetToken()); q != end {
		t.Fatalf("the token ends at %q, want the last event at %q", end, q)
	}
	checkPositions(t, c, p, q)
	page, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "a", Limit: 1}.Build())
	if err != nil || !page.GetMore() || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetPosition() != p {
		t.Fatal(page, err)
	}
	checkDelivery(t, c, out.GetToken())
	cuts, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var positions []string
	for _, cut := range cuts.GetCuts() {
		if cut.GetEndPosition() == "" {
			continue
		}
		r, err := c.ReadReplay(ctx, v.ReadReplayRequest_builder{StreamType: "cart", Source: cut.GetSource(), Shard: cut.GetShard(), EndPosition: cut.GetEndPosition(), Limit: 10}.Build())
		if err != nil || !r.GetDone() || r.GetNextPosition() != cut.GetEndPosition() {
			t.Fatal(r, err)
		}
		for _, rec := range r.GetRecords() {
			positions = append(positions, rec.GetPosition())
		}
	}
	if len(positions) != 2 || positions[0] != p || positions[1] != q {
		t.Fatal(positions)
	}
	checkInspection(t, c, p, q)
	checkState(t, c)
	checkSubscribers(t, c, out.GetToken())
}

func checkPositions(t *testing.T, c urdr.Cell, p, q string) {
	t.Helper()
	j, err := c.ShardOf(p)
	if err != nil || j < 0 || j >= c.Shards() {
		t.Fatal(j, err)
	}
	if k, err := c.ShardOf(q); err != nil || j != k {
		t.Fatal(k, err)
	}
	for _, tc := range []struct {
		a, b string
		want int
	}{{p, q, -1}, {q, p, 1}, {q, q, 0}} {
		if got, ok := c.ComparePositions(tc.a, tc.b); !ok || got != tc.want {
			t.Fatal(got, ok)
		}
	}
	at, err := store.ParsePosition(p)
	if err != nil || at.Epoch != c.Epoch() {
		t.Fatal(at, err)
	}
	foreign, lost, beyond := at, at, at
	foreign.Source += "x"
	lost.Epoch = store.NewEpoch()
	beyond.Shard = c.Shards()
	for _, bad := range []string{"", "bad", foreign.String(), lost.String(), beyond.String(), p[:len(p)-1], p + "A"} {
		if _, err := c.ShardOf(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(bad, err)
		}
		if _, ok := c.ComparePositions(p, bad); ok {
			t.Fatal(bad)
		}
	}
}

// checkKeys uses positions of this log whose keys the storage never issues. A
// client cannot tell, so the Cell must refuse them.
func checkKeys(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	added := []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}
	first, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: added}.Build())
	if err != nil {
		t.Fatal(err)
	}
	last := tokens.End(t, first.GetToken())
	at, err := store.ParsePosition(last)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{at.Key[:len(at.Key)-1], at.Key + "\x00", strings.Repeat("\x00", len(at.Key)), "key", strings.Repeat("\xff", store.MaxKey)} {
		bad := at
		bad.Key = key
		if j, err := c.ShardOf(bad.String()); key != "" && (err != nil || j != at.Shard) {
			t.Errorf("shard of the key %q = %d, %v", key, j, err)
		}
		replay := func(after, end string) error {
			req := v.ReadReplayRequest_builder{Source: at.Source, Shard: int32(at.Shard), AfterPosition: after, EndPosition: end, Limit: 1}.Build()
			_, err := c.ReadReplay(ctx, req)
			_, latest := c.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: req}.Build())
			if connect.CodeOf(err) != connect.CodeOf(latest) {
				t.Errorf("replay of the key %q fails with %v, and for an operator with %v", key, err, latest)
			}
			return err
		}
		// The position of a shard comes back in the cursor whether or not its
		// events are read, so a capture checks all of them.
		resume := []string{last, bad.String()}
		_, capture := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: resume}.Build())
		_, latest := c.ReadLatest(ctx, v.ReadLatestRequest_builder{ResumePositions: resume}.Build())
		_, read := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: bad.String()}.Build())
		_, passed := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "keys", Position: bad.String()}.Build())
		_, skip := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "keys", Position: bad.String()}.Build())
		for call, err := range map[string]error{"CaptureReplay": capture, "ReadLatest": latest, "SkipFailure": skip, "ReadEvent": read, "PassedEvent": passed, "ReadReplay after": replay(bad.String(), last), "ReadReplay end": replay("", bad.String())} {
			if key == "" && call == "ReadReplay after" {
				continue // An empty position is the beginning.
			}
			if connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("%s of the key %q: %v, want InvalidArgument", call, key, err)
			}
		}
	}
	for _, resume := range [][]string{{last}, {store.Position{Source: "another storage", Epoch: at.Epoch, Shard: at.Shard, Key: at.Key}.String()}, {store.Position{Source: at.Source, Epoch: store.NewEpoch(), Shard: at.Shard, Key: at.Key}.String()}, {"text"}, {""}} {
		_, capture := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: resume}.Build())
		_, latest := c.ReadLatest(ctx, v.ReadLatestRequest_builder{ResumePositions: resume}.Build())
		want := connect.CodeInvalidArgument
		if resume[0] == last {
			want = 0
		}
		for call, err := range map[string]error{"CaptureReplay": capture, "ReadLatest": latest} {
			if err == nil && want == 0 {
				continue
			}
			if connect.CodeOf(err) != want {
				t.Errorf("%s from %q: %v", call, resume, err)
			}
		}
	}
	// A position of the log that does not fail is another mistake.
	if _, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "keys", Position: last}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("SkipFailure of an event that did not fail: %v, want FailedPrecondition", err)
	}
	// An event can be caused by one of any other storage.
	cause := store.Position{Source: strings.Repeat("s", store.MaxSource), Epoch: strings.Repeat("e", store.MaxEpoch), Shard: store.MaxShards - 1, Key: strings.Repeat("\xff", store.MaxKey)}.String()
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "caused", StreamId: "a", Command: "add", CommandId: "k", CausedBy: cause, Events: added}.Build())
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: tokens.End(t, out.GetToken())}.Build())
	if err != nil || got.GetRecord().GetCausedBy() != cause {
		t.Errorf("the cause became %q, %v; want %q", got.GetRecord().GetCausedBy(), err, cause)
	}
	// Random text, so that a storage cannot make the key smaller. Names of other
	// characters can take more bytes than these.
	text := func(n int) string {
		var b strings.Builder
		for b.Len() < n {
			b.WriteString(rand.Text())
		}
		return b.String()[:n]
	}
	longest := store.Position{Source: text(store.MaxSource), Epoch: text(store.MaxEpoch), Shard: store.MaxShards - 1, Key: text(store.MaxKey)}.String()
	step := cellstate.StepPrefix(text(512), longest) + text(store.MaxStepName)
	if err := cellstate.Apply(ctx, c, 0, cellstate.Put(step, true, 0)); err != nil {
		t.Errorf("the state key of a step with %d bytes: %v", len(step), err)
	}
}

func checkDelivery(t *testing.T, c urdr.Cell, token string) {
	t.Helper()
	ctx := t.Context()
	const sub = "audit"
	check := func(want v.PassedResponse_Status, behind uint64) {
		t.Helper()
		wantPassed(t, c, sub, token, want)
		ps, err := c.SubscriberProgress(ctx, []string{sub})
		if err != nil || len(ps) != 1 || ps[0].Name != sub || ps[0].Source == "" || ps[0].TotalEvents != 2 || ps[0].Behind != behind {
			t.Fatal(ps, err)
		}
	}
	check(waiting, 2)
	grant, err := pullGrant(ctx, c, sub)
	if err != nil || len(grant.GetRecords()) != 2 || grant.GetGrantId() == "" {
		t.Fatal(grant, err)
	}
	renewed, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: sub, GrantId: grant.GetGrantId()}.Build())
	if err != nil || renewed.GetGrantId() == "" {
		t.Fatal(renewed, err)
	}
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: renewed.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	check(passed, 0)
}

func checkSubscribers(t *testing.T, c urdr.Cell, token string) {
	t.Helper()
	ctx := t.Context()
	start := func(name string, now bool) {
		t.Helper()
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromNow: &now}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	start("new", true)
	start("new", false)
	wantPassed(t, c, "new", token, outOfRange)
	const sub = "race"
	start(sub, false)
	start(sub, true)
	pull := func() (*v.PullResponse, error) { return pullGrant(ctx, c, sub) }
	pause := func(paused bool) {
		t.Helper()
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: paused}.Build()); err != nil {
			t.Fatal(err)
		}
		ps, err := c.SubscriberProgress(ctx, []string{sub})
		if err != nil || len(ps) != 1 || ps[0].Paused != paused {
			t.Fatal(ps, err)
		}
	}
	active, err := pull()
	if err != nil || active.GetGrantId() == "" {
		t.Fatal(active, err)
	}
	pause(true)
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: true}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("duplicate pause", err)
	}
	ack := func(g *v.PullResponse) {
		t.Helper()
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: g.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	ack(active)
	add := func(id string) {
		t.Helper()
		_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: "k", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	add("b")
	blocked := func() {
		t.Helper()
		if g, err := pull(); err != nil || g.GetGrantId() != "" || len(g.GetRecords()) != 0 {
			t.Fatal("grant while paused", g, err)
		}
	}
	blocked()
	pause(false)
	// Pull and pause race for the same lane. A grant that won the race
	// remains valid, but no later pull may acquire the next event.
	ready := make(chan struct{})
	var racing *v.PullResponse
	var raceErr error
	go func() { defer close(ready); racing, raceErr = pull() }()
	pause(true)
	<-ready
	if raceErr != nil {
		t.Fatal(raceErr)
	}
	if racing.GetGrantId() != "" {
		ack(racing)
	}
	add("c")
	blocked()
	pause(false)
	if g, err := pull(); err != nil || g.GetGrantId() == "" {
		t.Fatal("no grant after resume", g, err)
	}
}

func checkInspection(t *testing.T, c urdr.Cell, p, q string) {
	t.Helper()
	ctx := t.Context()
	one, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: p}.Build())
	if err != nil || one.GetRecord().GetPosition() != p || one.GetRecord().GetVersion() != 1 {
		t.Fatal(one, err)
	}
	latest, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{StreamType: "cart", Limit: 1}.Build())
	if err != nil || len(latest.GetRecords()) != 1 || latest.GetRecords()[0].GetPosition() != q || len(latest.GetCuts()) != 1 {
		t.Fatal(latest, err)
	}
	cut := latest.GetCuts()[0]
	page, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: v.ReadReplayRequest_builder{Source: cut.GetSource(), Shard: cut.GetShard(), AfterPosition: p, EndPosition: cut.GetEndPosition()}.Build()}.Build())
	if err != nil || !page.GetPage().GetDone() || len(page.GetPage().GetRecords()) != 1 || page.GetPage().GetRecords()[0].GetPosition() != q {
		t.Fatal(page, err)
	}
	heads, err := c.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: "cart", IdPrefix: "a", Limit: 1}.Build())
	if err != nil || len(heads.GetStreams()) != 1 {
		t.Fatal(heads, err)
	}
	head := heads.GetStreams()[0]
	if head.GetStreamType() != "cart" || head.GetStreamId() != "a" || head.GetVersion() != 2 || !head.HasUpdatedAt() {
		t.Fatal(heads)
	}
	for _, limit := range []uint32{1, 2} {
		a, err := c.ReadActivity(ctx, v.ReadActivityRequest_builder{SinceMicros: time.Now().Add(-time.Minute).UnixMicro(), BucketNanos: int64(time.Hour), Limit: limit}.Build())
		if err != nil || a.GetTotalEvents() != 2 || a.GetPartial() != (limit == 1) || len(a.GetCounts()) != 1 || a.GetCounts()[0].GetCount() != limit || a.GetCounts()[0].GetEvent() != "added" {
			t.Fatal(a, err)
		}
	}
}

func checkState(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	apply := func(changes ...*v.StateChange) error {
		_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: changes}.Build())
		return err
	}
	put := func(k string, data []byte, version int64) *v.StateChange {
		return v.StateChange_builder{Key: k, Value: data, IfVersion: version}.Build()
	}
	get := func(shard int32, keys ...string) []*v.StateEntry {
		t.Helper()
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: shard, Keys: keys}.Build())
		if err != nil || len(res.GetEntries()) != len(keys) {
			t.Fatal(res, err)
		}
		return res.GetEntries()
	}
	if got := get(0, "step/b")[0]; got.GetVersion() != 0 || got.GetKey() != "step/b" {
		t.Fatal(got)
	}
	// State from before a restore. The code differs from the one of a version
	// that has changed, which a client reads and writes again.
	info, err := c.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	from := func(epoch string) error {
		_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{put("step/epoch", nil, 0)}, SourceEpoch: epoch}.Build())
		return err
	}
	if err := from("other"); connect.CodeOf(err) != connect.CodeFailedPrecondition || !emission.IsRestored(err) {
		t.Fatal(err)
	}
	if got := get(0, "step/epoch")[0]; got.GetVersion() != 0 {
		t.Fatal(got)
	}
	if err := from(info.GetSourceEpoch()); err != nil {
		t.Fatal(err)
	}
	large := make([]byte, 150000)
	large[149999] = 9
	if err := apply(put("step/b", large, 0), put("step/a", nil, -1), put("step/z", nil, 0)); err != nil {
		t.Fatal(err)
	}
	large[0] = 5
	if err := apply(put("step/c", nil, 0), put("step/b", nil, 0)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	got := get(0, "step/c", "step/b", "step/z")
	if got[0].GetVersion() != 0 || got[1].GetVersion() != 1 || len(got[1].GetValue()) != 150000 || got[1].GetValue()[0] != 0 || got[1].GetValue()[149999] != 9 || got[2].GetVersion() != 1 {
		t.Fatal("atomic state change or large value mismatch")
	}
	for _, after := range []string{"", "step/a"} {
		out, err := c.ScanState(ctx, v.ScanStateRequest_builder{Prefix: "step/", After: after, Limit: 1}.Build())
		if err != nil || len(out.GetEntries()) != 1 || out.GetEntries()[0].GetKey() <= after || out.GetEntries()[0].GetKey() > "step/b" {
			t.Fatal(out, err)
		}
	}
	if c.Shards() > 1 && get(1, "step/b")[0].GetVersion() != 0 {
		t.Fatal("state crossed shards")
	}
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- apply(put("step/b", []byte{2}, 1)) }()
	}
	a, b := <-errs, <-errs
	if a == nil {
		a, b = b, a
	}
	if b != nil || connect.CodeOf(a) != connect.CodeAborted || get(0, "step/b")[0].GetVersion() != 2 {
		t.Fatal(a, b)
	}
	if err := apply(v.StateChange_builder{Key: "step/b", Delete: true, IfVersion: 2}.Build()); err != nil || get(0, "step/b")[0].GetVersion() != 0 {
		t.Fatal(err)
	}
	if _, err := c.ScanState(ctx, v.ScanStateRequest_builder{Shard: int32(c.Shards()), Limit: 1}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
}

func checkLimits(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	for _, id := range []string{"", "x\x00y", strings.Repeat("x", 513), "\xff"} {
		if _, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id}.Build()); err == nil || id != "\xff" && connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("invalid id of length %d: %v", len(id), err)
		}
	}
	if _, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: strings.Repeat("x", 512)}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ count, size, limit int }{{257, 1, 256}, {1, 70000, 65536}, {18, 60000, 1048576}} {
		e := v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, tc.size)}.Build()
		events := make([]*v.DecidedEvent, tc.count)
		for i := range events {
			events[i] = e
		}
		_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "limits", Command: "add", CommandId: "k", Events: events}.Build())
		actual := tc.count
		if tc.size > 1 {
			actual *= proto.Size(e)
		}
		if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), fmt.Sprint(tc.limit)) || !strings.Contains(err.Error(), fmt.Sprint(actual)) {
			t.Errorf("want actual %d and limit %d, got %v", actual, tc.limit, err)
		}
	}
}

// pullGroup pulls for a registered View or Action.
func pullGroup(ctx context.Context, c urdr.Cell, name string) (*v.PullResponse, error) {
	registered, err := cellstate.Contracts(ctx, c, []string{name})
	if err != nil {
		return nil, err
	}
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: cellstate.ContractID(registered[0])}.Build())
	return d.GetGrant(), err
}

// pullGrant pulls for a subscriber without a contract.
func pullGrant(ctx context.Context, c interface {
	PullDelivery(context.Context, *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error)
}, name string) (*v.PullResponse, error) {
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
	return d.GetGrant(), err
}
