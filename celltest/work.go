package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// checkDelivered changes the steps of a Reactor under its grant. One
// transaction has to compare the grant and write the step.
func checkDelivered(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "work", 2)
	a, b := p.streams[0], p.streams[1]
	mail, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "mail", FromNow: new(true), Contract: v.GroupContract_builder{
		Handlers: []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "mail"}.Build()},
	}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.add(a, 1)
	d := p.granted(1, "a1")
	put := func(name string, n int64) *v.StateChange {
		return cellstate.Put(cellstate.StepPrefix("work", p.at[a][0])+name, "x", n)
	}
	r := v.ApplyDeliveryRequest_builder{SourceEpoch: c.Epoch(), Subscriber: "work", GrantId: d.GetGrant().GetGrantId(), Position: p.at[a][0], Changes: []*v.StateChange{put("charge", 0)}}.Build()
	edited := func(edit func(*v.ApplyDeliveryRequest)) *v.ApplyDeliveryRequest {
		out := proto.CloneOf(r)
		edit(out)
		return out
	}
	want := func(what string, r *v.ApplyDeliveryRequest, code connect.Code) {
		t.Helper()
		_, err := c.ApplyDelivery(ctx, r)
		if err == nil && code == 0 {
			return
		}
		wantCode(t, what, err, code)
	}
	stored := func(name string) uint64 {
		t.Helper()
		shard, err := c.ShardOf(p.at[a][0])
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(shard), Keys: []string{put(name, 0).GetKey()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.GetEntries()[0].GetVersion()
	}
	with := func(changes ...*v.StateChange) *v.ApplyDeliveryRequest {
		return edited(func(r *v.ApplyDeliveryRequest) { r.SetChanges(changes) })
	}
	want("a step", r, 0)
	want("a step that exists", r, connect.CodeAborted)
	p.pause(true)
	want("a step while the subscriber is paused", with(put("paused", 0)), 0)
	p.pause(false)
	p.add(b, 1)
	r.SetChanges([]*v.StateChange{put("late", 0)})
	want("another epoch", edited(func(r *v.ApplyDeliveryRequest) { r.SetSourceEpoch("other") }), connect.CodeFailedPrecondition)
	want("no epoch", edited(func(r *v.ApplyDeliveryRequest) { r.SetSourceEpoch("") }), connect.CodeInvalidArgument)
	want("no change", with(), connect.CodeInvalidArgument)
	want("the step of another subscriber", with(cellstate.Put(cellstate.StepPrefix("mail", p.at[a][0])+"late", "x", 0)), connect.CodeInvalidArgument)
	want("the step of another event", with(cellstate.Put(cellstate.StepPrefix("work", p.at[b][0])+"late", "x", 0)), connect.CodeInvalidArgument)
	want("a timer", with(cellstate.Put(cellstate.TimerPrefix+"late", "x", 0)), connect.CodeInvalidArgument)
	want("a record of the Cell", with(cellstate.Put(cellstate.ContractKey("work"), "x", 0)), connect.CodeInvalidArgument)
	want("an event outside the grant", edited(func(r *v.ApplyDeliveryRequest) {
		r.SetPosition(p.at[b][0])
		r.SetChanges([]*v.StateChange{cellstate.Put(cellstate.StepPrefix("work", p.at[b][0])+"late", "x", 0)})
	}), connect.CodeInvalidArgument)
	want("another subscriber", edited(func(r *v.ApplyDeliveryRequest) {
		r.SetSubscriber("mail")
		r.SetChanges([]*v.StateChange{cellstate.Put(cellstate.StepPrefix("mail", p.at[a][0])+"late", "x", 0)})
	}), connect.CodeFailedPrecondition)

	// The steps of an Action belong to a processing ID, which only
	// RecordEffect checks.
	action, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "mail", ContractId: mail.GetContractId()}.Build())
	if err != nil || len(action.GetGrant().GetRecords()) == 0 {
		t.Fatal(action, err)
	}
	pos := action.GetGrant().GetRecords()[0].GetPosition()
	want("the grant of an Action", v.ApplyDeliveryRequest_builder{SourceEpoch: c.Epoch(), Subscriber: "mail", GrantId: action.GetGrant().GetGrantId(), Position: pos,
		Changes: []*v.StateChange{cellstate.Put(cellstate.StepPrefix("mail", pos)+"late", "x", 0)}}.Build(), connect.CodeFailedPrecondition)

	p.acked(d, v.AckRequest_builder{MaxRetries: new(uint32(0)), Blocked: p.fails(a, 1)})
	want("a step after the acknowledgement", r, connect.CodeFailedPrecondition)
	p.pause(true)
	p.pause(false)
	r.SetGrantId(p.granted(1, "a1 b1").GetGrant().GetGrantId())
	if _, err := p.skip(ctx, p.at[a][0]); err != nil {
		t.Fatal(err)
	}
	want("a step of a skipped event", r, connect.CodeFailedPrecondition)
	if stored("charge") != 1 || stored("paused") != 1 || stored("late") != 0 {
		t.Error("the state does not match the answers")
	}
}
