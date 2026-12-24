package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// worker changes state because of the events that its grant delivers.
type worker struct {
	*parker
	contract string
}

func newWorker(t *testing.T, c urdr.Cell, sub string, group *v.GroupContract) *worker {
	t.Helper()
	p := newParker(t, c, sub+"-events", 2)
	out, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: sub, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.sub = sub
	return &worker{p, out.GetContractId()}
}

// next returns the grant that holds the only unread event of a stream.
func (w *worker) next(id string) (position string, work *v.DeliveredWork) {
	w.t.Helper()
	d, err := w.PullDelivery(w.t.Context(), v.PullDeliveryRequest_builder{Subscriber: w.sub, ContractId: w.contract, MaxParked: 1}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	for _, rec := range d.GetGrant().GetRecords() {
		if rec.GetStreamId() == id {
			return rec.GetPosition(), v.DeliveredWork_builder{SourceEpoch: w.Epoch(), Subscriber: w.sub, GrantId: d.GetGrant().GetGrantId(), Position: rec.GetPosition()}.Build()
		}
	}
	w.t.Fatal("no grant with an event of", id, d)
	return "", nil
}

func (w *worker) apply(work *v.DeliveredWork, shard int32, changes ...*v.StateChange) error {
	_, err := w.ApplyDelivery(w.t.Context(), v.ApplyDeliveryRequest_builder{Work: work, Shard: shard, Changes: changes}.Build())
	return err
}

func (w *worker) stored(shard int32, key string) uint64 {
	w.t.Helper()
	out, err := w.GetState(w.t.Context(), v.GetStateRequest_builder{Shard: shard, Keys: []string{key}}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	return out.GetEntries()[0].GetVersion()
}

func cartAction(ids ...string) *v.GroupContract {
	g := new(v.GroupContract)
	for _, id := range ids {
		g.SetHandlers(append(g.GetHandlers(), v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: id}.Build()))
	}
	return g
}

// checkDelivered changes steps and timers under a grant. One transaction has to
// compare the grant and the owner, also for a timer on another shard.
func checkDelivered(t *testing.T, open func(*testing.T) urdr.Cell) {
	for _, tc := range []struct {
		name  string
		group *v.GroupContract
		id    string
	}{
		{"reactor", nil, ""},
		{"action", cartAction("mail", "text"), "mail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorker(t, open(t), "work", tc.group)
			last := int32(w.Shards() - 1)
			a, b := w.streams[0], w.streams[1]
			w.add(a, 1)
			position, work := w.next(a)
			work.SetProcessingId(tc.id)
			step := cellstate.WorkSteps(work) + "charge"
			put := func(key string, n int64) *v.StateChange { return cellstate.Put(key, "x", n) }
			want := func(what string, err error, code connect.Code) {
				t.Helper()
				if connect.CodeOf(err) != code {
					t.Errorf("%s = %v, want %v", what, err, code)
				}
			}
			edited := func(edit func(*v.DeliveredWork)) *v.DeliveredWork {
				out := proto.CloneOf(work)
				edit(out)
				return out
			}
			if err := w.apply(work, 0, put(step, 0)); err != nil {
				t.Fatal(err)
			}
			if err := w.apply(work, last, put("timer/work/remind/1", 0), put("due/remind", 0)); err != nil {
				t.Fatal(err)
			}
			want("a step that exists", w.apply(work, 0, put(step, 0)), connect.CodeAborted)
			refusals := map[string]struct {
				work *v.DeliveredWork
				key  string
				code connect.Code
			}{
				"another epoch":        {edited(func(d *v.DeliveredWork) { d.SetSourceEpoch("other") }), "timer/x", connect.CodeFailedPrecondition},
				"no epoch":             {edited(func(d *v.DeliveredWork) { d.SetSourceEpoch("") }), "timer/x", connect.CodeInvalidArgument},
				"another subscriber":   {edited(func(d *v.DeliveredWork) { d.SetSubscriber("work-events") }), "timer/x", connect.CodeFailedPrecondition},
				"another handler":      {edited(func(d *v.DeliveredWork) { d.SetProcessingId("other") }), "timer/x", connect.CodeFailedPrecondition},
				"the step of another":  {work, cellstate.StepPrefix("other", position) + "charge", connect.CodeInvalidArgument},
				"a record of the Cell": {work, cellstate.ContractKey("work"), connect.CodeInvalidArgument},
			}
			w.add(b, 1)
			refusals["an event outside the grant"] = struct {
				work *v.DeliveredWork
				key  string
				code connect.Code
			}{edited(func(d *v.DeliveredWork) { d.SetPosition(w.at[b][0]) }), "timer/x", connect.CodeInvalidArgument}
			for what, r := range refusals {
				want(what, w.apply(r.work, last, put(r.key, cellstate.Any)), r.code)
				if n := w.stored(last, r.key); n > 0 && r.key == "timer/x" {
					t.Errorf("%s was written", what)
				}
			}
			if tc.id != "" {
				_, err := w.ApplyState(t.Context(), v.ApplyStateRequest_builder{Changes: []*v.StateChange{put(step, cellstate.Any)}}.Build())
				want("a step of an Action without its grant", err, connect.CodeFailedPrecondition)
			}
			if _, err := w.Ack(t.Context(), v.AckRequest_builder{Subscriber: w.sub, GrantId: work.GetGrantId()}.Build()); err != nil {
				t.Fatal(err)
			}
			want("a step after the acknowledgement", w.apply(work, 0, put(step+"-late", 0)), connect.CodeFailedPrecondition)
			want("a timer after the acknowledgement", w.apply(work, last, put("timer/x", 0)), connect.CodeFailedPrecondition)
			if w.stored(0, step) != 1 || w.stored(0, step+"-late") != 0 || w.stored(last, "timer/x") != 0 {
				t.Error("the state does not match the answers")
			}
		})
	}
}

// checkDeliveredSkipped skips an event while a worker has it.
func checkDeliveredSkipped(t *testing.T, c urdr.Cell) {
	w := newWorker(t, c, "work", nil)
	a := w.streams[0]
	w.add(a, 1)
	position, work := w.next(a)
	_, err := w.Ack(t.Context(), v.AckRequest_builder{Subscriber: w.sub, GrantId: work.GetGrantId(), MaxBackoffMillis: 1,
		Blocked: v.ParkedEvent_builder{Position: position, Error: "no"}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	id := w.granted(1, "a1").GetGrant().GetGrantId()
	work.SetGrantId(id)
	timer := func(key string) error {
		return w.apply(work, 0, cellstate.Put("timer/"+key, "x", 0))
	}
	if err := timer("before"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.SkipFailure(t.Context(), v.SkipFailureRequest_builder{Subscriber: w.sub, Position: position, Actor: "operator"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := timer("after"); connect.CodeOf(err) != connect.CodeFailedPrecondition || w.stored(0, "timer/after") != 0 {
		t.Fatalf("a timer of a skipped event = %v", err)
	}
}
