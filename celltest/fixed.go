package celltest

import (
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/recovery"
)

// fixedSender drives an Action whose handler sends without a record.
type fixedSender struct {
	*parker
	name, contract string
	group          *v.GroupContract
}

func newFixedSender(t *testing.T, c urdr.Cell, streams int) *fixedSender {
	t.Helper()
	f := &fixedSender{parker: newParker(t, c, "events", streams), name: "mirror"}
	f.group = v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "send", OptionalProcessing: true, FixedSends: []*v.FixedDestination{
			v.FixedDestination_builder{Name: "shop", Procedure: "/shop/Pay", Source: "remote", Epoch: "one", Operation: "pay", TargetRules: "v1"}.Build(),
		}}.Build(),
	}}.Build()
	sub, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: f.name, Contract: f.group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	f.contract = sub.GetContractId()
	return f
}

// next waits for a grant of the wanted events.
func (f *fixedSender) next(want string) string {
	f.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		d, err := f.PullDelivery(f.t.Context(), v.PullDeliveryRequest_builder{Subscriber: f.name, ContractId: f.contract, MaxParked: 16}.Build())
		if err != nil {
			f.t.Fatal(err)
		}
		if id := d.GetGrant().GetGrantId(); id != "" {
			if got := f.events(d); got != want {
				f.t.Fatalf("granted %s, want %s", got, want)
			}
			return id
		}
	}
	f.t.Fatalf("no grant of %s", want)
	return ""
}

func (f *fixedSender) release(id string) {
	f.t.Helper()
	if _, err := f.ReleaseGrant(f.t.Context(), v.ReleaseGrantRequest_builder{Subscriber: f.name, GrantId: id}.Build()); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixedSender) ends(r v.AckRequest_builder) {
	f.t.Helper()
	r.Subscriber, r.MaxBackoffMillis = f.name, 1
	if _, err := f.Ack(f.t.Context(), r.Build()); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixedSender) wantDelivered(after, end string) {
	f.t.Helper()
	d, err := f.ReadDelivered(f.t.Context(), v.ReadDeliveredRequest_builder{Subscriber: f.name}.Build())
	if err != nil {
		f.t.Fatal(err)
	}
	if d.GetEndPosition() != end || d.GetAfterPosition() != after {
		f.t.Fatalf("delivered (%q, %q], want (%q, %q]", d.GetAfterPosition(), d.GetEndPosition(), after, end)
	}
}

func (f *fixedSender) erase(stream string) error {
	_, err := f.DeleteStream(f.t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: stream, IgnoredSubscribers: []string{f.name, f.sub}}.Build())
	return err
}

func (f *fixedSender) skip(position string) error {
	_, err := f.SkipFailure(f.t.Context(), v.SkipFailureRequest_builder{Subscriber: f.name, Position: position, Actor: "operator"}.Build())
	return err
}

func (f *fixedSender) pause(paused bool) uint64 {
	f.t.Helper()
	if _, err := f.PauseSubscriber(f.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: f.name, Paused: paused}.Build()); err != nil {
		f.t.Fatal(err)
	}
	state, err := f.GetState(f.t.Context(), v.GetStateRequest_builder{Subscriber: f.name}.Build())
	if err != nil {
		f.t.Fatal(err)
	}
	return state.GetGeneration()
}

// report is of one accepted send of the event.
func (f *fixedSender) report(position string) *v.RecordFixedSendsRequest {
	r := effectRequest(f.name, "", position, f.Epoch())
	fixed := r.GetSend().GetResend()
	d := v.Decision_builder{Source: fixed.GetSource(), Epoch: fixed.GetEpoch(), Operation: fixed.GetOperation(), CommandId: fixed.GetCommandId(), InputDigest: fixed.GetInputDigest(), Outcome: v.Decision_OUTCOME_ACCEPTED}.Build()
	return v.RecordFixedSendsRequest_builder{Subscriber: f.name, SourceEpoch: f.Epoch(), Position: position, ProcessingId: "send", Complete: true,
		Sends: []*v.FixedSend{v.FixedSend_builder{Send: r.GetSend(), Decision: d}.Build()}}.Build()
}

func (f *fixedSender) operates(position string, generation uint64) *v.RecordFixedSendsRequest {
	r := f.report(position)
	r.SetOperator(v.RecordFixedSendsRequest_Operator_builder{ContractId: f.contract, Generation: generation, Actor: "alice"}.Build())
	return r
}

func (f *fixedSender) records(r *v.RecordFixedSendsRequest, want connect.Code) {
	f.t.Helper()
	_, err := f.RecordFixedSends(f.t.Context(), r)
	if want == 0 && err != nil || want != 0 && connect.CodeOf(err) != want {
		f.t.Fatalf("want code %v, got %v", want, err)
	}
}

func wantProtected(t *testing.T, what string, err error) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "not settled") {
		t.Fatalf("%s: %v", what, err)
	}
}

// checkFixedDelivered follows how far the Cell delivered. Nothing that ends a
// grant lowers it, and what is parked stays protected.
func checkFixedDelivered(t *testing.T, c urdr.Cell) {
	f := newFixedSender(t, c, 2)
	a, b := f.streams[0], f.streams[1]
	f.add(a, 2)
	f.add(b, 1)
	f.wantDelivered("", "")
	id := f.next("a1 a2 b1")
	f.wantDelivered("", f.at[b][0])
	f.release(id)
	f.add(b, 1)
	f.wantDelivered("", f.at[b][0])
	wantProtected(t, "delete after a release", f.erase(a))

	id = f.next("a1 a2 b1 b2")
	f.ends(v.AckRequest_builder{GrantId: id, ThroughPosition: f.at[a][0]})
	f.wantDelivered(f.at[a][0], f.at[b][1])
	wantProtected(t, "delete after a part", f.erase(a))

	id = f.next("a2 b1 b2")
	f.ends(v.AckRequest_builder{GrantId: id, Park: []*v.ParkedEvent{f.fails(b, 1)}})
	f.wantDelivered(f.at[b][1], f.at[b][1])
	wantProtected(t, "delete a parked stream", f.erase(b))
	if err := f.erase(a); err != nil {
		t.Fatalf("delete what the Action passed: %v", err)
	}
	f.release(f.next("b1 b2"))
	f.wantDelivered(f.at[b][1], f.at[b][1])
	wantProtected(t, "delete after a retry", f.erase(b))
}

// checkFixedSends settles events by their worker and by an operator, and tries
// to give them up before that.
func checkFixedSends(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	f := newFixedSender(t, c, 2)
	a, b := f.streams[0], f.streams[1]
	f.add(a, 1)
	f.add(b, 2)
	f.ends(v.AckRequest_builder{GrantId: f.next("a1 b1 b2"), Park: []*v.ParkedEvent{f.fails(b, 1)}})
	first := f.at[b][0]
	wantProtected(t, "skip", f.skip(first))

	id := f.next("b1 b2")
	worker := func(position string) *v.RecordFixedSendsRequest {
		r := f.report(position)
		r.SetGrantId(id)
		return r
	}
	for name, change := range map[string]func(*v.RecordFixedSendsRequest){
		"destination": func(r *v.RecordFixedSendsRequest) { r.GetSends()[0].GetSend().SetDestination("elsewhere") },
		"epoch": func(r *v.RecordFixedSendsRequest) {
			r.GetSends()[0].GetSend().GetResend().SetEpoch("two")
			r.GetSends()[0].GetDecision().SetEpoch("two")
		},
		"handler": func(r *v.RecordFixedSendsRequest) { r.SetSends(nil); r.SetProcessingId("other") },
	} {
		r := worker(first)
		change(r)
		if _, err := f.RecordFixedSends(ctx, r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("another %s: %v", name, err)
		}
	}
	part := worker(first)
	part.SetComplete(false)
	f.records(part, 0)
	other := worker(first)
	other.GetSends()[0].GetDecision().SetOutcome(v.Decision_OUTCOME_REJECTED)
	f.records(other, connect.CodeFailedPrecondition)
	tracked := effectRequest(f.name, id, first, c.Epoch())
	if _, err := c.RecordEffect(ctx, tracked); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("track a fixed send: %v", err)
	}
	wantProtected(t, "skip with an unfinished set", f.skip(first))
	for _, key := range cellstate.FixedKeys(part) {
		_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{v.StateChange_builder{Key: key, IfVersion: -1, Value: []byte("{}")}.Build()}}.Build())
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("write %s: %v", key, err)
		}
	}
	f.records(f.operates(first, 1), connect.CodeFailedPrecondition) // It runs.
	generation := f.pause(true)
	f.records(f.operates(first, generation), connect.CodeFailedPrecondition) // Its worker has a grant.
	f.release(id)
	f.records(worker(first), connect.CodeAborted)
	f.add(b, 1)
	f.records(f.operates(f.at[b][2], generation), connect.CodeFailedPrecondition) // Never delivered.
	f.records(f.operates(f.at[a][0], generation), connect.CodeFailedPrecondition) // Passed.
	f.records(f.operates(first, generation+1), connect.CodeAborted)
	foreign := f.operates(first, generation)
	foreign.GetOperator().SetContractId("other")
	f.records(foreign, connect.CodeFailedPrecondition)
	f.records(f.operates(first, generation), 0)
	f.records(f.operates(first, generation), 0)
	fewer := f.operates(first, generation)
	fewer.SetSends(nil)
	f.records(fewer, connect.CodeFailedPrecondition)
	wantProtected(t, "delete with an unsettled event", f.erase(b))
	audits, _, err := cellstate.Requests(ctx, c, cellstate.RequestFilter{Name: f.name})
	if err != nil || len(audits) != 2 || audits[0].Kind != cellstate.RequestReconcileFixedSends || audits[0].Position != first || audits[0].Actor != "alice" {
		t.Fatalf("audits %+v: %v", audits, err)
	}

	f.pause(false)
	if err := f.skip(first); err != nil {
		t.Fatal(err)
	}
	generation = f.pause(true)
	f.records(f.operates(f.at[b][1], generation), 0)
	if err := f.erase(b); err != nil { // Its last event was never delivered.
		t.Fatal(err)
	}

	moved := proto.CloneOf(f.group)
	_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "thief", Contract: moved}.Build())
	if !cellstate.Incompatible(err) {
		t.Fatalf("another owner: %v", err)
	}
	moved.GetHandlers()[0].GetFixedSends()[0].SetEpoch("two")
	_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: f.name, Contract: moved}.Build())
	if !cellstate.Incompatible(err) || !strings.Contains(err.Error(), "fixed sends") {
		t.Fatalf("another destination: %v", err)
	}
}

// CheckFixedLostLane clears a lane with lose, as an operator can do in the
// database. The Cell then cannot know how far the Action was delivered, so its
// next start takes every event of the shard for delivered.
func CheckFixedLostLane(t *testing.T, c urdr.Cell, lose func(subscriber string)) {
	f := newFixedSender(t, c, 1)
	a := f.streams[0]
	f.add(a, 2)
	f.release(f.next("a1 a2"))
	lose(f.name)
	f.wantDelivered("", "")
	if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: f.name, Contract: f.group}.Build()); err != nil {
		t.Fatal(err)
	}
	f.wantDelivered("", f.at[a][1])
	wantProtected(t, "delete after a lost lane", f.erase(a))
}

// checkRestoredFixedSends restores a backup from before the first grant. The
// workers of the lost time can have sent everything that the log still has.
func checkRestoredFixedSends(t *testing.T, s Storage) {
	f := newFixedSender(t, restored{s, t}.open().Cell, 2)
	a, b := f.streams[0], f.streams[1]
	f.add(a, 2)
	f.add(b, 1)
	backup := s.Backup(t)
	// The copy can end older connections.
	reopen := func(r restored) {
		parker := *f.parker
		parker.Cell = r.open().Cell
		f.parker = &parker
	}
	reopen(restored{s, t})
	f.ends(v.AckRequest_builder{GrantId: f.next("a1 a2 b1"), ThroughPosition: f.at[a][1]})
	f.wantDelivered(f.at[a][1], f.at[b][0])

	r := restored{backup(), t}
	r.restart()
	reopen(r)
	last := f.at[b][0]
	f.wantDelivered("", last)
	wantProtected(t, "delete after a restore", f.erase(a))
	state, err := f.GetState(t.Context(), v.GetStateRequest_builder{Subscriber: f.name}.Build())
	if err != nil {
		t.Fatal(err)
	}
	f.records(f.operates(f.at[a][0], state.GetGeneration()), 0)
	wantProtected(t, "delete with an unsettled event after a restore", f.erase(a))
	f.records(f.operates(f.at[a][1], state.GetGeneration()), 0)
	if err := f.erase(a); err != nil {
		t.Fatal(err)
	}

	// An event of the new epoch was never delivered.
	f.add(b, 1)
	f.wantDelivered("", last)
	f.records(f.operates(f.at[b][1], state.GetGeneration()), connect.CodeFailedPrecondition)
	// The backup can also lack the Action that sent.
	known := f.name
	f.name = "unknown"
	f.group.GetHandlers()[0].SetProcessingId("unknown")
	if _, err := f.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: f.name, Contract: f.group}.Build()); err != nil {
		t.Fatal(err)
	}
	f.wantDelivered("", last)
	_, err = f.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: b, IgnoredSubscribers: []string{f.name, f.sub, known}}.Build())
	wantProtected(t, "delete what an unknown Action can have sent", err)
}

// erasing drives the erasure of a stream that the Action and the subscriber of
// the parker may miss.
type erasing struct {
	*fixedSender
	op, stream string
	outside    bool
}

func (e *erasing) begin() {
	e.t.Helper()
	if _, err := e.BeginErasure(e.t.Context(), v.BeginErasureRequest_builder{SourceEpoch: e.Epoch(), OperationId: e.op, StreamType: "cart", StreamId: e.stream,
		IgnoredSubscribers: []string{e.name, e.sub}, RecordedOutside: e.outside}.Build()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *erasing) decide() error {
	_, err := e.DecideErasure(e.t.Context(), v.DecideErasureRequest_builder{SourceEpoch: e.Epoch(), OperationId: e.op}.Build())
	return err
}

func (e *erasing) finish() {
	e.t.Helper()
	if _, err := e.FinishErasure(e.t.Context(), v.FinishErasureRequest_builder{SourceEpoch: e.Epoch(), OperationId: e.op}.Build()); err != nil {
		e.t.Fatal(err)
	}
}

// checkFixedErasure erases a stream while its Action gets the events. Until the
// decision they count like for a deletion, and after it nobody gets them, although
// they are still there.
func checkFixedErasure(t *testing.T, c urdr.Cell) {
	f := newFixedSender(t, c, 2)
	a, b := f.streams[0], f.streams[1]
	f.add(a, 2)
	f.add(b, 1)
	e := &erasing{fixedSender: f, op: "forget", stream: a}
	e.begin()
	f.release(f.next("a1 a2 b1"))
	err := e.decide()
	wantProtected(t, "decide after a grant during the erasure", err)
	if !emission.IsDraining(err) {
		t.Fatal("the erasure does not wait for the sends:", err)
	}
	generation := f.pause(true)
	f.records(f.operates(f.at[a][0], generation), 0)
	wantProtected(t, "decide with one unsettled event", e.decide())
	f.records(f.operates(f.at[a][1], generation), 0)
	f.pause(false)

	// This worker has the events when the erasure is decided.
	grant := f.next("a1 a2 b1")
	if err := e.decide(); err != nil {
		t.Fatal(err)
	}
	r := effectRequest(f.name, grant, f.at[a][0], f.Epoch())
	r.GetSend().SetName("late")
	r.GetSend().GetResend().SetCommandId(strings.TrimPrefix(cellstate.EffectKey(r.GetSend()), cellstate.EffectPrefix))
	if _, err := f.RecordEffect(t.Context(), r); err == nil {
		t.Fatal("a send for an event of a decided erasure")
	}
	f.release(grant)
	f.release(f.next("b1"))
	e.finish()
	f.ends(v.AckRequest_builder{GrantId: f.next("b1")})
	f.wantDelivered(f.at[b][0], f.at[b][0])
}

// checkRestoredFixedErasure restores a backup from before the first grant. The
// ledger says that a stream was erased since, which had settled its sends. The
// other stream stays protected.
func checkRestoredFixedErasure(t *testing.T, s Storage) {
	ctx := t.Context()
	ledger := recovery.ErasureDirectory(t.TempDir())
	f := newFixedSender(t, restored{s, t}.open().Cell, 2)
	a, b := f.streams[0], f.streams[1]
	f.add(a, 2)
	f.add(b, 1)
	backup := s.Backup(t)
	reopen := func(r restored) {
		parker := *f.parker
		parker.Cell = r.open().Cell
		f.parker = &parker
	}
	reopen(restored{s, t})
	e := &erasing{fixedSender: f, op: "forget", stream: a, outside: true}
	e.begin()
	entry := recovery.Erasure{Source: f.PositionInfo().GetSource(), Epoch: f.Epoch(), Operation: e.op, StreamType: "cart", StreamID: a}
	if err := ledger.PrepareErasure(ctx, entry); err != nil {
		t.Fatal(err)
	}
	f.release(f.next("a1 a2 b1"))
	generation := f.pause(true)
	f.records(f.operates(f.at[a][0], generation), 0)
	f.records(f.operates(f.at[a][1], generation), 0)
	if err := e.decide(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.FinishErasure(ctx, entry, recovery.ErasureDecided); err != nil {
		t.Fatal(err)
	}

	r := restored{backup(), t}
	st := r.recovery()
	if err := st.Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := st.Reconcile(ctx, ledger); err != nil {
			t.Fatal(err)
		}
	}
	report, err := st.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Resume(ctx, approve(report)); err != nil {
		t.Fatal(err)
	}
	reopen(r)
	f.wantDelivered("", f.at[b][0])
	h, err := f.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: a}.Build())
	if err != nil || len(h.GetRecords()) != 0 {
		t.Fatalf("the erased stream has %v, %v", h, err)
	}
	other := &erasing{fixedSender: f, op: "another", stream: b, outside: true}
	other.begin()
	wantProtected(t, "decide after a restore", other.decide())
	f.pause(false)
	f.release(f.next("b1"))
}
