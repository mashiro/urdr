package celltest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/urdrtest"
)

// checkGroupSource covers a subscriber that starts from a fixed group. The App
// can say which contract it expects there.
func checkGroupSource(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	group := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "task", EventUnion: "tasks.v1.TaskEvent", Cases: []string{"created"}}.Build(),
	}}.Build()
	source, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "source", Contract: group}.Build())
	if err != nil {
		t.Fatal(err)
	}
	copyFrom := func(name string, contract *string) error {
		_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromSubscriber: new("source"), FromContractId: contract}.Build())
		return err
	}
	for _, other := range []string{"", "other"} {
		if err := copyFrom("copy", &other); !cellstate.Incompatible(err) || connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("copying from another contract than %q = %v, want an incompatible contract", other, err)
		}
	}
	if err := copyFrom("copy", new(source.GetContractId())); err != nil {
		t.Fatal(err)
	}
	if err := copyFrom("unaware", nil); err != nil {
		t.Fatal(err)
	}
	// Once it has a position, the source does not matter.
	if err := copyFrom("copy", new("other")); err != nil {
		t.Fatal(err)
	}
	// A refusal for good differs from a source that may still start.
	_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "source", FromSubscriber: new("nobody")}.Build())
	if !cellstate.Incompatible(err) {
		t.Fatalf("a reactor under the name of a View = %v, want an incompatible contract", err)
	}
	stored, err := c.GetState(ctx, v.GetStateRequest_builder{Keys: []string{cellstate.ContractKey("source"), cellstate.ContractKey("copy")}}.Build())
	if err != nil || stored.GetEntries()[0].GetVersion() != 1 || stored.GetEntries()[1].GetVersion() != 0 {
		t.Fatal(stored, err)
	}
}

// triedCell tells when the Cell has answered the first start of a subscriber.
type triedCell struct {
	urdr.Cell
	name  string
	tried chan error
}

func (c triedCell) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	out, err := c.Cell.StartSubscriber(ctx, r)
	if r.GetSubscriber() == c.name {
		select {
		case c.tried <- err:
		default:
		}
	}
	return out, err
}

// checkGroupLateSource starts a reactor from a View that no process has started
// yet. Waiting for the View repairs that, but not another subscriber under its
// name.
func checkGroupLateSource(t *testing.T, c urdr.Cell, written bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	release := func(c urdr.Cell) (*urdr.App, *urdr.View, *urdr.Reactor, *urdr.Command[tasks.Task, *task.CreateTaskRequest]) {
		app := urdr.New(c)
		s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		nothing := func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil }
		list := urdr.NewView(app, "list")
		urdr.Observe(list, s, nothing)
		heir := urdr.NewReactor(app, "heir", urdr.WithStart(urdr.FromReactor("list")))
		urdr.Observe(heir, s, nothing)
		return app, list, heir, task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
	}
	tried := triedCell{c, "heir", make(chan error, 1)}
	first, _, heir, create := release(tried)
	write := func(id string) string {
		t.Helper()
		out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "one"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.Token
	}
	before := ""
	if written {
		before = write("before")
	}

	// A subscriber without a contract, started or not, under the same names.
	copyFrom := func(name, from, contract string) error {
		_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromSubscriber: &from, FromContractId: &contract}.Build())
		return err
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "reactor"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := copyFrom("wrong", "reactor", "contract"); !cellstate.Incompatible(err) {
		t.Errorf("copying a View from a reactor = %v, want an incompatible contract", err)
	}
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "paused", Paused: true}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, from := range []string{"nobody", "paused"} {
		for _, contract := range []string{"", "contract"} {
			err := copyFrom("early-"+from+contract, from, contract)
			if cellstate.Incompatible(err) || (connect.CodeOf(err) == connect.CodeFailedPrecondition) != written {
				t.Errorf("copying contract %q from %s = %v", contract, from, err)
			}
		}
	}

	urdrtest.Run(t, first, urdr.Only(heir))
	select {
	case err := <-tried.tried:
		if (err != nil) != written {
			t.Errorf("the first start = %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, list, _, _ := release(c)
	urdrtest.Run(t, second, urdr.Only(list))
	if err := list.Await(ctx, before); err != nil {
		t.Fatal("list", err)
	}
	// The reactor has its place only after it started from the View.
	if before != "" {
		if err := heir.Await(ctx, before); err != nil && connect.CodeOf(err) != connect.CodeOutOfRange {
			t.Fatal("heir", err, heir.Err())
		}
	}
	if err := heir.Await(ctx, write("after")); err != nil {
		t.Fatal("heir", err, heir.Err())
	}
}

// checkGroupRace starts a name as a group and as a reactor at once. The stored
// contract has to tell which one won.
func checkGroupRace(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	group := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "task", EventUnion: "tasks.v1.TaskEvent", Cases: []string{"created"}}.Build(),
	}}.Build()
	for i := range 8 {
		name := fmt.Sprintf("race-%d", i)
		start := func(contract *v.GroupContract) error {
			_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: contract}.Build())
			return err
		}
		reactor := make(chan error, 1)
		go func() { reactor <- start(nil) }()
		asGroup, asReactor := start(group), <-reactor
		stored, err := c.GetState(ctx, v.GetStateRequest_builder{Keys: []string{cellstate.ContractKey(name)}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		won, lost := asGroup, asReactor
		if stored.GetEntries()[0].GetVersion() == 0 {
			won, lost = lost, won
		}
		if won != nil || !cellstate.Incompatible(lost) {
			t.Fatalf("group = %v, reactor = %v, stored = %v", asGroup, asReactor, stored)
		}
	}
}

func checkGroups(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	refused := func(err error) {
		t.Helper()
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("want FailedPrecondition, got %v", err)
		}
	}
	register := func(name string, ids ...string) *urdr.App {
		a := urdr.New(c)
		s := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
		group := urdr.NewAction(a, name)
		for _, id := range ids {
			urdr.On(group, s, (*task.TaskEvent).GetCreated, id, func(context.Context, urdr.ActionContext, *task.Created) error { return nil })
		}
		return a
	}
	// Only one registration may acquire the same processing ID.
	results := make(chan error, 2)
	start := make(chan struct{})
	for _, name := range []string{"east", "west"} {
		a := register(name, "race")
		go func() {
			<-start
			results <- a.Migrate(ctx)
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	must(first)
	refused(second)

	app := urdr.New(c)
	s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
	view := urdr.NewView(app, "list")
	applied := make(chan string, 2)
	urdr.ObserveBatch(view, s, func(_ context.Context, events []urdr.Delivery[*task.TaskEvent]) error {
		for _, d := range events {
			applied <- d.Position
		}
		return nil
	})
	action := urdr.NewAction(app, "notify")
	sent := make(chan string, 4)
	for _, id := range []string{"mail", "text"} {
		urdr.On(action, s, (*task.TaskEvent).GetCreated, id, func(_ context.Context, a urdr.ActionContext, _ *task.Created) error {
			sent <- a.Effect("notice")
			return nil
		})
	}
	must(app.Migrate(ctx))
	must(register("notify", "mail", "text").Migrate(ctx))
	refused(register("notify", "text", "mail").Migrate(ctx))
	refused(register("notify", "mail").Migrate(ctx))
	refused(register("other", "free", "mail").Migrate(ctx))
	must(register("another", "free").Migrate(ctx))
	refused(register("list", "relabel").Migrate(ctx))
	for _, parked := range []int{0, 4} {
		other := urdr.New(c)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](other, "task")
		list := urdr.NewView(other, "list", urdr.WithMaxParked(parked))
		urdr.ObserveBatch(list, stream, func(context.Context, []urdr.Delivery[*task.TaskEvent]) error { return nil })
		if parked == 0 {
			// Shard ordering cannot take over stream-ordered progress.
			refused(other.Migrate(ctx))
		} else {
			must(other.Migrate(ctx))
		}
	}
	single := urdr.New(c)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](single, "task")
	urdr.Observe(urdr.NewView(single, "list"), stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
	refused(single.Migrate(ctx))
	_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "notify"}.Build())
	refused(err)
	_, err = c.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: "notify", HandlerVersion: 1}.Build())
	refused(err)
	checkGroupSource(t, c)
	checkGroupRace(t, c)
	out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "group", Title: "first"}.Build())
	must(err)
	for _, name := range []string{"list", "notify"} {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
		must(err)
		if !d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
			t.Fatalf("unregistered worker got %v", d)
		}
	}
	// A failed fixed group cannot be advanced by an operator skip.
	group := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "task", EventUnion: "tasks.v1.TaskEvent", Cases: []string{"created"}}.Build(),
	}}.Build()
	started, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "blocked", Contract: group}.Build())
	must(err)
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "blocked", ContractId: started.GetContractId()}.Build())
	must(err)
	blocked := v.ParkedEvent_builder{Position: tokens.End(t, out.Token), Error: "unavailable"}.Build()
	_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "blocked", GrantId: d.GetGrant().GetGrantId(), Blocked: blocked, MaxBackoffMillis: 1}.Build())
	must(err)
	_, err = c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "blocked", Position: tokens.End(t, out.Token), Actor: "operator"}.Build())
	refused(err)
	urdrtest.Run(t, app, urdr.Only(view, action))
	must(view.Await(ctx, out.Token))
	must(action.Await(ctx, out.Token))
	if len(applied) != 1 || <-applied == "" || len(sent) != 2 {
		t.Fatal("expected one projection and two notifications")
	}
	if a, b := <-sent, <-sent; a == b {
		t.Fatal("two processing IDs shared a key")
	}
}

// checkGroupCrossSource runs two processes that each start a reactor from a
// group of the other one. Neither may hold back what the other waits for, over
// one step or several.
func checkGroupCrossSource(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// Each reactor that copies names its source.
	sources := map[string]string{"a": "", "b": "", "from-a": "a", "from-b": "b", "relay": "from-a", "end": "relay"}
	release := func() (*urdr.App, map[string]*urdr.Reactor, *urdr.Command[tasks.Task, *task.CreateTaskRequest]) {
		app := urdr.New(c)
		s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
		all := map[string]*urdr.Reactor{}
		for name, source := range sources {
			opts := []urdr.ReactorOption{urdr.WithHandlerVersion(2)}
			if source != "" {
				opts = append(opts, urdr.WithStart(urdr.FromReactor(source)))
			}
			all[name] = urdr.NewReactor(app, name, opts...)
			urdr.Observe(all[name], s, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
		}
		return app, all, task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
	}
	first, one, create := release()
	second, two, _ := release()
	write := func(id string) string {
		t.Helper()
		out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "one"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.Token
	}
	before := write("before")
	urdrtest.Run(t, first, urdr.Only(one["a"], one["from-b"], one["relay"]))
	urdrtest.Run(t, second, urdr.Only(two["b"], two["from-a"], two["end"]))
	for name := range sources {
		if err := one[name].Await(ctx, before); err != nil && connect.CodeOf(err) != connect.CodeOutOfRange {
			t.Fatal(name, err)
		}
	}
	after := write("after")
	for name := range sources {
		if err := one[name].Await(ctx, after); err != nil {
			t.Fatal(name, err)
		}
	}
}

// checkGroupLostContract deletes the contract of a View. Its lanes still name
// it, so neither another subscriber nor an operator can take it for a Reactor.
func checkGroupLostContract(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	contract := func(revision uint64) *v.GroupContract {
		return v.GroupContract_builder{View: true, Revision: revision, Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}}.Build(),
		}}.Build()
	}
	start := func(name string, contract *v.GroupContract, from string) error {
		r := v.StartSubscriberRequest_builder{Subscriber: name, Contract: contract}
		if from != "" {
			r.FromSubscriber = &from
		}
		_, err := c.StartSubscriber(ctx, r.Build())
		return err
	}
	want := func(what string, err error, code connect.Code) {
		t.Helper()
		if connect.CodeOf(err) != code {
			t.Errorf("%s = %v, want %v", what, err, code)
		}
	}
	out, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "list", Contract: contract(1)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := start("mail", nil, ""); err != nil {
		t.Fatal(err)
	}
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	written, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	position := tokens.End(t, written.GetToken())
	pull := func(name, id string) *v.PullDeliveryResponse {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: id}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	fail := func(name, id string) {
		t.Helper()
		d := pull(name, id)
		blocked := v.ParkedEvent_builder{Position: position, Error: "down"}.Build()
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Blocked: blocked, MaxBackoffMillis: 1}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	fail("list", out.GetContractId())
	fail("mail", "")

	key := cellstate.ContractKey("list")
	stored, err := c.GetState(ctx, v.GetStateRequest_builder{Keys: []string{key}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	replace := func(change *v.StateChange) {
		t.Helper()
		if err := cellstate.Apply(ctx, c, 0, change); err != nil {
			t.Fatal(err)
		}
	}
	other, err := proto.Marshal(contract(2))
	if err != nil {
		t.Fatal(err)
	}
	skip := v.SkipFailureRequest_builder{Subscriber: "list", Position: position, Actor: "operator"}.Build()
	version := v.SetHandlerVersionRequest_builder{Subscriber: "list", HandlerVersion: 1}.Build()
	for when, change := range map[string]*v.StateChange{
		"missing":    cellstate.Delete(key, cellstate.Any),
		"of another": v.StateChange_builder{Key: key, Value: other, IfVersion: cellstate.Any}.Build(),
	} {
		replace(change)
		want(when+": a Reactor under the name", start("list", nil, ""), connect.CodeDataLoss)
		want(when+": a Reactor that copies under the name", start("list", nil, "mail"), connect.CodeDataLoss)
		want(when+": the same contract", start("list", contract(1), ""), connect.CodeDataLoss)
		want(when+": another contract", start("list", contract(2), ""), connect.CodeDataLoss)
		want(when+": a copy", start("copy", nil, "list"), connect.CodeDataLoss)
		protected := connect.CodeFailedPrecondition
		if when == "missing" {
			protected = connect.CodeDataLoss
		}
		// Whether an event can be skipped depends on the contract.
		_, err := c.SkipFailure(ctx, skip)
		want(when+": a skip", err, connect.CodeDataLoss)
		_, err = c.SetHandlerVersion(ctx, version)
		want(when+": a handler version", err, protected)
		if d := pull("list", ""); !d.GetSuperseded() {
			t.Errorf("%s: a worker without the contract got %v", when, d)
		}
		if err := start("mail", nil, ""); err != nil {
			t.Errorf("%s: another subscriber: %v", when, err)
		}
	}
	// An operator can skip for a Reactor, and restoring the contract is enough.
	skip.SetSubscriber("mail")
	if _, err := c.SkipFailure(ctx, skip); err != nil {
		t.Error(err)
	}
	replace(v.StateChange_builder{Key: key, Value: stored.GetEntries()[0].GetValue(), IfVersion: cellstate.Any}.Build())
	if err := start("list", contract(1), ""); err != nil {
		t.Error("with the contract restored:", err)
	}
	if err := start("copy", nil, "list"); err != nil {
		t.Error("a copy with the contract restored:", err)
	}
}
