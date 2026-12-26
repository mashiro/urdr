package celltest

import (
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// recorded is a Cell whose erasures are in a ledger, as an App keeps them.
type recorded struct {
	*erasureCell
	ledger recovery.ErasureLedger
	views  []string
}

func (r restored) erasures(ledger recovery.ErasureLedger, views ...string) *recorded {
	r.t.Helper()
	e := &erasureCell{&viewCell{emissionCell: &emissionCell{Cell: r.open().Cell, t: r.t}, contracts: map[string]string{}}}
	e.read()
	return &recorded{e, ledger, views}
}

func (r *recorded) reopened(s restored) *recorded { return s.erasures(r.ledger, r.views...) }

func (r *recorded) entry(id string) recovery.Erasure {
	return recovery.Erasure{Source: r.PositionInfo().GetSource(), Epoch: r.epoch, Operation: "op-" + id, StreamType: "order", StreamID: id, Views: r.views}
}

func (r *recorded) begin(id string) {
	r.t.Helper()
	r.mustBeginErasure("op-"+id, id, func(b *v.BeginErasureRequest) { b.SetRecordedOutside(true) })
}

func (r *recorded) prepare(id string) {
	r.t.Helper()
	r.must(r.ledger.PrepareErasure(r.t.Context(), r.entry(id)))
}

func (r *recorded) end(id string, result recovery.ErasureResult) {
	r.t.Helper()
	r.must(r.ledger.FinishErasure(r.t.Context(), r.entry(id), result))
}

func (r *recorded) decided(id string) {
	r.t.Helper()
	for _, view := range r.views {
		r.must(r.ready("op-"+id, view, false))
	}
	r.must(r.decide("op-" + id))
}

func (r *recorded) erased(id string) {
	r.t.Helper()
	r.decided(id)
	r.end(id, recovery.ErasureDecided)
	for _, view := range r.views {
		r.must(r.confirm("op-"+id, view))
	}
	r.must(r.finish("op-" + id))
}

func (r *recorded) aborted(id string) {
	r.t.Helper()
	r.must(r.abortErasure("op-" + id))
	r.end(id, recovery.ErasureAborted)
	r.must(r.release("op-" + id))
}

// checkRestoredErasures restores a backup from the middle of several erasures.
// The ledger knows what happened to them since.
func checkRestoredErasures(t *testing.T, s Storage) {
	ctx := t.Context()
	ledger := recovery.ErasureDirectory(t.TempDir())
	old := restored{s, t}.erasures(ledger, "list")
	old.extend(declare(orders()))
	old.dependents()
	streams := []string{"kept", "before", "decided", "aborting", "gone", "released", "open", "erased", "aborted"}
	positions := map[string]string{}
	for _, id := range streams {
		old.must(old.commitAt(id, placed, paid))
		h, err := old.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "order", StreamId: id}.Build())
		old.must(err)
		positions[id] = h.GetRecords()[0].GetPosition()
	}
	for _, name := range []string{"list@v1", "list@v2", "mail", "stock"} {
		old.work(name)
	}
	for _, id := range []string{"before", "decided", "aborting", "gone", "released", "open"} {
		old.begin(id)
		old.prepare(id)
	}
	old.erased("before")
	old.decided("decided")
	old.must(old.abortErasure("op-aborting"))
	restore := s.Backup(t)
	old = old.reopened(restored{s, t}) // The copy can end older connections.
	// The backup has nothing of these ends, and does not know the last two.
	old.erased("gone")
	old.aborted("released")
	for _, id := range []string{"erased", "aborted"} {
		old.begin(id)
		old.prepare(id)
	}
	old.erased("erased")
	old.aborted("aborted")
	elsewhere := old.entry("open")
	elsewhere.Source = "another cell"
	old.must(ledger.PrepareErasure(ctx, elsewhere))

	r := restored{restore(), t}
	st, epoch := r.recovery(), recovery.NewEpoch()
	wantCode(t, "a storage that is not isolated", st.Reconcile(ctx, ledger), connect.CodeFailedPrecondition)
	problems := func() (*recovery.Report, []string) {
		t.Helper()
		report, err := st.Inspect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var found []string
		for _, p := range report.Problems {
			found = append(found, p.Check+": "+p.Detail)
		}
		return report, found
	}
	old.must(st.Isolate(ctx, epoch))
	wantCode(t, "no ledger", st.Reconcile(ctx, nil), connect.CodeInvalidArgument)
	report, found := problems()
	if len(found) != 1 || !strings.HasPrefix(found[0], "erasures: ") {
		t.Errorf("before the ledger was read: %q", found)
	}
	wantCode(t, "opening without the ledger", st.Resume(ctx, approve(report)), connect.CodeFailedPrecondition)
	old.must(st.Reconcile(ctx, ledger))
	report, found = problems()
	if len(found) != 1 || !strings.Contains(found[0], `"op-open"`) {
		t.Errorf("after the ledger was read: %q", found)
	}
	wantCode(t, "opening with an unknown end", st.Resume(ctx, approve(report)), connect.CodeFailedPrecondition)
	old.end("open", recovery.ErasureAborted)
	for range 2 {
		old.must(st.Reconcile(ctx, ledger))
	}
	report, found = problems()
	if len(found) != 0 {
		t.Fatalf("after every end is known: %q", found)
	}
	old.must(st.Resume(ctx, approve(report)))
	wantCode(t, "an open storage", st.Reconcile(ctx, ledger), connect.CodeFailedPrecondition)
	ends := map[string]recovery.ErasureResult{}
	old.must(ledger.VisitErasures(ctx, func(e recovery.Erasure, result recovery.ErasureResult) error {
		if e.Source == old.PositionInfo().GetSource() {
			ends[e.StreamID] = result
		}
		return nil
	}))

	now := r.erasures(ledger, "list")
	if len(now.running()) != 0 {
		t.Errorf("still running: %q", now.running())
	}
	now.shows("after the restore")
	for id, want := range map[string][]string{
		"before":   {"preparing by user:7", "decided by user:7", "erased by user:7"},
		"decided":  {"preparing by user:7", "decided by user:7", "erased by "},
		"aborting": {"preparing by user:7", "aborting by user:7", "aborted by "},
		"gone":     {"preparing by user:7", "erased by "},
		"released": {"preparing by user:7", "aborted by "},
		"open":     {"preparing by user:7", "aborted by "},
		"erased":   {"erased by "},
		"aborted":  nil, // The backup never had it.
	} {
		log, _, err := cellstate.Requests(ctx, now, cellstate.RequestFilter{Operation: "op-" + id})
		now.must(err)
		var got []string
		for _, e := range slices.Backward(log) {
			got = append(got, e.Stage+" by "+e.Actor)
		}
		if !slices.Equal(got, want) {
			t.Errorf("the history of the erasure of %s has %q, want %q", id, got, want)
		}
	}
	for _, id := range streams[1:] {
		want, stage := recovery.ErasureAborted, v.StreamErasure_STAGE_ABORTED
		if slices.Contains([]string{"before", "decided", "gone", "erased"}, id) {
			want, stage = recovery.ErasureDecided, v.StreamErasure_STAGE_ERASED
		}
		if ends[id] != want {
			t.Errorf("the ledger says %q about %s, want %q", ends[id], id, want)
		}
		// The ID stays the one of this operation.
		op, err := now.beginErasure("op-"+id, id, func(b *v.BeginErasureRequest) { b.SetRecordedOutside(true) })
		if err != nil || op.GetStage() != stage || op.GetEpoch() != old.epoch {
			t.Errorf("the operation on %s is %v, %v; want %v", id, op, err, stage)
		}
		if want == recovery.ErasureDecided {
			if n := now.length(id); n != 0 {
				t.Errorf("%d events of %s came back", n, id)
			}
			_, err := now.ReadEvent(ctx, v.ReadEventRequest_builder{Position: positions[id]}.Build())
			now.want("an event of "+id, err, code(connect.CodeNotFound))
			now.want("a command on "+id, now.commitAt(id, placed), cellatomic.IsDeleted)
		} else {
			now.must(now.commitAt(id, paid))
		}
	}
	now.must(now.commitAt("kept", paid))
	now.want("a deletion past the ledger", now.deleteStream("kept"), refused)
	state, err := now.ReadView(ctx, v.ReadViewRequest_builder{View: "list"}.Build())
	if err != nil || len(state.GetState().GetErasures()) != 0 {
		t.Error("the View is still in an erasure:", state, err)
	}
}

// checkForeignLedger refuses a ledger that cannot be the one of the storage, and
// uses one to delete what was deleted without it.
func checkForeignLedger(t *testing.T, s Storage) {
	ctx := t.Context()
	ledger := recovery.ErasureDirectory(t.TempDir())
	r := restored{s, t}
	old := r.erasures(ledger)
	old.extend(declare(orders()))
	for _, id := range []string{"a", "b", "c", "done"} {
		old.must(old.commitAt(id, placed))
	}
	restore := s.Backup(t)
	old = old.reopened(r) // The copy can end older connections.
	old.must(old.deleteStream("b"))
	old.begin("a")
	old.prepare("a")
	old.decided("a")
	old.begin("done")
	old.prepare("done")
	old.erased("done")

	st := r.recovery()
	old.must(st.Isolate(ctx, recovery.NewEpoch()))
	empty := recovery.ErasureDirectory(t.TempDir())
	wantCode(t, "a ledger without the decision", st.Reconcile(ctx, empty), connect.CodeFailedPrecondition)
	stale := recovery.ErasureDirectory(t.TempDir())
	old.must(stale.PrepareErasure(ctx, old.entry("a")))
	old.must(stale.FinishErasure(ctx, old.entry("a"), recovery.ErasureDecided))
	wantCode(t, "a ledger without the last erasure that ended", st.Reconcile(ctx, stale), connect.CodeFailedPrecondition)
	opposite := recovery.ErasureDirectory(t.TempDir())
	old.must(opposite.PrepareErasure(ctx, old.entry("a")))
	old.must(opposite.FinishErasure(ctx, old.entry("a"), recovery.ErasureAborted))
	wantCode(t, "a ledger with the other end", st.Reconcile(ctx, opposite), connect.CodeFailedPrecondition)
	other := recovery.ErasureDirectory(t.TempDir())
	entry := old.entry("a")
	entry.StreamID = "c"
	old.must(other.PrepareErasure(ctx, entry))
	old.must(other.FinishErasure(ctx, entry, recovery.ErasureDecided))
	wantCode(t, "a ledger with another stream", st.Reconcile(ctx, other), connect.CodeFailedPrecondition)
	if report, err := st.Inspect(ctx); err != nil || len(report.Problems) == 0 {
		t.Error("the storage could open:", report, err)
	}

	back := restored{restore(), t}
	st = back.recovery()
	old.must(st.Isolate(ctx, recovery.NewEpoch()))
	// Nobody wrote the plain deletion down, so an operator does.
	old.prepare("b")
	old.end("b", recovery.ErasureDecided)
	old.end("a", recovery.ErasureDecided)
	old.must(st.Reconcile(ctx, ledger))
	report, err := st.Inspect(ctx)
	if err != nil || len(report.Problems) != 0 {
		t.Fatal(report, err)
	}
	old.must(st.Resume(ctx, approve(report)))
	now := back.erasures(ledger)
	now.wantGone("a")
	now.wantGone("b")
	now.wantGone("done")
	now.must(now.commitAt("c", paid))
}

// checkRestoredWork restores a stream that still had scheduled commands and an
// unresolved send, all of which ended before its erasure.
func checkRestoredWork(t *testing.T, s Storage) {
	ctx := t.Context()
	ledger := recovery.ErasureDirectory(t.TempDir())
	r := restored{s, t}
	old := r.erasures(ledger)
	old.extend(declare(orders()))
	old.must(old.start("pay", v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []string{"placed"}, ProcessingId: "send"}.Build(),
	}}.Build(), false))
	past, later := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	old.must(old.commitAt("a", placed))
	// A subscriber can get any ready shard first. Take the grant for
	// the stream we erase before making another stream ready.
	grant := old.pull("pay").GetGrant()
	if len(grant.GetRecords()) != 1 || grant.GetRecords()[0].GetStreamId() != "a" {
		t.Fatalf("expected a grant for a, got %v", grant.GetRecords())
	}
	old.must(old.commitAt("b", paid))
	waiting := old.mustReserve("waiting", later, "b", "a")
	fired := old.mustReserve("fired", past, "a")
	old.mustReserve("other", later, "b")
	firing, err := timerCaller{old.Cell}.claim(ctx, "fired", fired)
	old.must(err)
	send := effectRequest("pay", grant.GetGrantId(), grant.GetRecords()[0].GetPosition(), old.epoch)
	_, err = old.RecordEffect(ctx, send)
	old.must(err)
	restore := s.Backup(t)

	old = old.reopened(r) // The copy can end older connections.
	old.must(old.decideTimer("waiting", waiting, v.TimerDecision_KIND_CANCEL))
	old.must(timerCaller{old.Cell}.settle(ctx, "fired", firing))
	send.SetDecision(decided(send.GetSend()))
	send.SetAfter(1)
	_, err = old.RecordEffect(ctx, send)
	old.must(err)
	_, err = old.Ack(ctx, v.AckRequest_builder{Subscriber: "pay", GrantId: grant.GetGrantId()}.Build())
	old.must(err)
	old.begin("a")
	old.prepare("a")
	old.erased("a")

	back := restored{restore(), t}
	st := back.recovery()
	old.must(st.Isolate(ctx, recovery.NewEpoch()))
	for range 2 {
		old.must(st.Reconcile(ctx, ledger))
	}
	report, err := st.Inspect(ctx)
	old.must(err)
	if len(report.Problems) != 0 || report.Schedules != 1 {
		t.Fatal(report)
	}
	old.must(st.Resume(ctx, approve(report)))
	now := back.erasures(ledger)
	now.wantGone("a")
	all, err := cellstate.Schedules(ctx, now.Cell, store.ScheduleFilter{})
	if err != nil || len(all) != 1 || all[0].Timer.ID != "other" {
		t.Error("scheduled commands:", all, err)
	}
	sends, err := cellstate.PendingSends(ctx, now.Cell, &v.ListPendingSendsRequest{})
	if err != nil || len(sends.GetSends()) != 0 {
		t.Error("unresolved sends:", sends, err)
	}
	if kept := recordOf(t, now.Cell, send.GetSend()); kept != nil {
		t.Error("the request of the erased stream is back:", kept)
	}
	now.want("a command of the erased stream", now.decideTimer("waiting", waiting, v.TimerDecision_KIND_CANCEL), code(connect.CodeNotFound))
	now.want("a firing of the erased stream", now.decideTimer("fired", fired, v.TimerDecision_KIND_GIVE_UP), code(connect.CodeNotFound))
}

// checkOverlappingLedger refuses an old copy of the ledger after erasures that
// ran beside each other.
func checkOverlappingLedger(t *testing.T, s Storage) {
	ctx := t.Context()
	ledger, stale := recovery.ErasureDirectory(t.TempDir()), recovery.ErasureDirectory(t.TempDir())
	r := restored{s, t}
	old := r.erasures(ledger)
	old.extend(declare(orders()))
	for _, id := range []string{"a", "b", "c"} {
		old.must(old.commitAt(id, placed))
	}
	old.begin("a")
	old.prepare("a")
	old.must(stale.PrepareErasure(ctx, old.entry("a")))
	old.begin("b")
	old.decided("a")
	old.end("a", recovery.ErasureDecided)
	old.must(stale.FinishErasure(ctx, old.entry("a"), recovery.ErasureDecided))
	old.prepare("b")
	old.erased("b")
	old.must(old.finish("op-a"))

	st := r.recovery()
	old.must(st.Isolate(ctx, recovery.NewEpoch()))
	wantCode(t, "a copy from before one of the erasures", st.Reconcile(ctx, stale), connect.CodeFailedPrecondition)
	old.must(st.Reconcile(ctx, ledger))
}
