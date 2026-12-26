package celltest

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// runViews checks how a Cell moves the serving generation of a tracked View.
func runViews(t *testing.T, open func(*testing.T) urdr.Cell) {
	for name, check := range map[string]func(*testing.T, *viewCell){
		"dependency":       checkViewDependency,
		"switch":           checkViewSwitch,
		"cut":              checkViewCut,
		"abort":            checkViewAbort,
		"late":             checkViewLateStage,
		"rebuild":          checkViewRebuild,
		"rebuild-work":     checkViewRebuildOtherWork,
		"upcaster":         checkViewUpcaster,
		"retire":           checkViewRetire,
		"omission":         checkViewOmission,
		"restore-omission": checkRestoredOmission,
		"skip-ledger":      checkSkipLedger,
		"waiting":          checkViewWaiting,
		"operations":       checkOperations,
	} {
		t.Run(name, func(t *testing.T) {
			c := open(t)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			e := &viewCell{emissionCell: &emissionCell{Cell: c, t: t}, contracts: map[string]string{}}
			e.read()
			e.extend(declare(orders()))
			check(t, e)
		})
	}
}

type viewCell struct {
	*emissionCell
	contracts map[string]string
}

func orderHandler(cases ...string) *v.GroupHandler {
	return v.GroupHandler_builder{StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: cases}.Build()
}

// generation is the contract of a generation whose tables have the given ID.
func generation(id string, cases ...string) *v.GroupContract {
	return v.GroupContract_builder{View: true, Batch: true, Generation: id, Handlers: []*v.GroupHandler{orderHandler(cases...)}}.Build()
}

// waiter is the contract of an Action that waits for the View "list".
func waiter(id string, public bool, cases ...string) *v.GroupContract {
	h := orderHandler(cases...)
	h.SetProcessingId(id)
	h.SetWaits([]*v.ViewWait{v.ViewWait_builder{View: "list", Public: public}.Build()})
	return v.GroupContract_builder{Handlers: []*v.GroupHandler{h}}.Build()
}

func (e *viewCell) start(name string, g *v.GroupContract, fromNow bool) error {
	r := v.StartSubscriberRequest_builder{Subscriber: name, Contract: g}
	if fromNow {
		r.FromNow = new(true)
	}
	out, err := e.StartSubscriber(e.t.Context(), r.Build())
	if err == nil {
		e.contracts[name] = out.GetContractId()
	}
	return err
}

func (e *viewCell) place(n int32) {
	e.t.Helper()
	e.read()
	e.must(e.commit(e.order(orders(), fmt.Sprint("o", e.commands), 0, n)))
}

func (e *viewCell) pull(name string) *v.PullDeliveryResponse {
	e.t.Helper()
	out, err := e.PullDelivery(e.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, ContractId: e.contracts[name], MaxParked: 4}.Build())
	if err != nil || out.GetSuperseded() {
		e.t.Fatal(out, err)
	}
	return out
}

// work acknowledges all that a subscriber gets and counts the events.
func (e *viewCell) work(name string) (events int) {
	e.t.Helper()
	for {
		out := e.pull(name)
		if out.GetGrant().GetGrantId() == "" {
			return events
		}
		events += len(out.GetGrant().GetRecords())
		_, err := e.Ack(e.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: out.GetGrant().GetGrantId()}.Build())
		e.must(err)
	}
}

func (e *viewCell) wantWork(name string, events int) {
	e.t.Helper()
	if got := e.work(name); got != events {
		e.t.Errorf("%s got %d events, want %d", name, got, events)
	}
}

func (e *viewCell) beginSwitch(id, from, to string, rebuild bool) (*v.ViewSwitch, error) {
	out, err := e.BeginViewSwitch(e.t.Context(), v.BeginViewSwitchRequest_builder{SourceEpoch: e.epoch, OperationId: id, View: "list", From: from, To: to, Rebuild: rebuild, Actor: operator}.Build())
	return out.GetOperation(), err
}

func (e *viewCell) mustSwitch(id, from, to string, rebuild bool) *v.ViewSwitch {
	e.t.Helper()
	op, err := e.beginSwitch(id, from, to, rebuild)
	if err != nil || op.GetStage() != v.ViewSwitch_STAGE_CUT || len(op.GetCut()) != e.Shards() || len(op.GetLastDependent()) != e.Shards() {
		e.t.Fatal(op, err)
	}
	return op
}

func (e *viewCell) stageOf(op *v.ViewSwitch) *v.EmissionStage {
	return v.EmissionStage_builder{SourceEpoch: e.epoch, OperationId: op.GetId(), Number: op.GetNumber(), Actor: operator}.Build()
}

func (e *viewCell) prepare(op *v.ViewSwitch) error {
	_, err := e.PrepareViewSwitch(e.t.Context(), v.PrepareViewSwitchRequest_builder{Stage: e.stageOf(op)}.Build())
	return err
}

func (e *viewCell) activateView(op *v.ViewSwitch) error {
	_, err := e.ActivateViewSwitch(e.t.Context(), v.ActivateViewSwitchRequest_builder{Stage: e.stageOf(op)}.Build())
	return err
}

func (e *viewCell) abortView(op *v.ViewSwitch) error {
	_, err := e.AbortViewSwitch(e.t.Context(), v.AbortViewSwitchRequest_builder{Stage: e.stageOf(op)}.Build())
	return err
}

func (e *viewCell) wantServing(name string) *v.ViewState {
	e.t.Helper()
	out, err := e.ReadView(e.t.Context(), v.ReadViewRequest_builder{View: "list"}.Build())
	if err != nil || out.GetState().GetServing() != name {
		e.t.Fatalf("the View is %v, %v; want %s", out, err, name)
	}
	return out.GetState()
}

var refused = code(connect.CodeFailedPrecondition)

// checkViewDependency covers what an Action may wait for.
func checkViewDependency(t *testing.T, e *viewCell) {
	err := e.start("mail", waiter("mail", true, "placed"), false)
	e.want("a View that has not started", err, cellstate.WaitsForSource)
	e.place(placed)
	e.must(e.start("list@v1", generation("one", "placed"), true))
	e.must(e.start("list@v2", generation("two", "placed", "paid"), false))
	e.wantServing("list@v1") // The first one, whatever comes later.

	e.want("events before the start of the View", e.start("mail", waiter("mail", true, "placed"), false), cellstate.Incompatible)
	e.want("a case that the View does not apply", e.start("mail", waiter("mail", false, "placed", "paid"), true), cellstate.Incompatible)
	view := generation("three", "placed")
	view.GetHandlers()[0].SetWaits([]*v.ViewWait{v.ViewWait_builder{View: "list"}.Build()})
	e.want("a View that waits for a View", e.start("other@v1", view, false), code(connect.CodeInvalidArgument))
	twice := waiter("mail", true, "placed")
	twice.GetHandlers()[0].SetWaits(append(twice.GetHandlers()[0].GetWaits(), twice.GetHandlers()[0].GetWaits()...))
	e.want("the same View twice", e.start("mail", twice, true), code(connect.CodeInvalidArgument))

	// A refusal leaves nothing behind, so the same name can start later.
	e.must(e.start("mail", waiter("mail", true, "placed"), true))
	e.must(e.start("mail", waiter("mail", true, "placed"), true))
	if got := e.wantServing("list@v1").GetDependents(); !slices.Equal(got, []string{"mail"}) {
		t.Error("the dependents are", got)
	}
	// Another condition is another contract, also for work that was done.
	e.want("a condition added later", e.start("mail", waiter("mail", false, "placed"), true), cellstate.Incompatible)
}

// dependents starts two generations and one Action for each condition.
func (e *viewCell) dependents() {
	e.t.Helper()
	e.must(e.start("list@v1", generation("one", "placed", "paid"), false))
	e.must(e.start("list@v2", generation("two", "placed", "paid"), false))
	e.must(e.start("mail", waiter("mail", true, "placed"), false))
	e.must(e.start("stock", waiter("stock", false, "paid"), false))
}

func checkViewSwitch(t *testing.T, e *viewCell) {
	e.dependents()
	e.place(placed)
	e.place(paid)
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	if op.GetFromGeneration() != "one" || op.GetToGeneration() != "two" || !slices.Equal(op.GetDependents(), []string{"mail"}) {
		t.Fatal(op)
	}
	again := e.mustSwitch("s1", "list@v1", "list@v2", false)
	if again.GetNumber() != op.GetNumber() || !slices.EqualFunc(again.GetCut(), op.GetCut(), func(a, b *v.EmissionCut) bool { return a.GetPosition() == b.GetPosition() }) {
		t.Error("a repeated call found another cut:", again)
	}
	e.read()
	e.want("an event that needs the public generation", e.commit(e.order(orders(), "late", 0, placed)), emission.IsClosed)
	// Every other event goes on, but the generations stop at the cut.
	for range 2 * e.Shards() {
		e.place(paid)
	}
	e.want("a cut with work left", e.prepare(op), emission.IsDraining)
	e.wantWork("list@v1", 2)
	e.wantWork("list@v2", 2)
	e.want("an Action with work left", e.prepare(op), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "mail")
	})
	e.want("an activation before the work is done", e.activateView(op), refused)
	e.wantWork("mail", 2+2*e.Shards()) // It does not stop at the cut.
	e.must(e.prepare(op))
	e.must(e.prepare(op))

	e.want("another switch", second(e.beginSwitch("s2", "list@v2", "list@v1", false)), refused)
	e.want("a change of the emission contract", second(e.begin("e1", declare(orders()))), refused)
	e.want("the ID of the switch for a change", second(e.begin("s1", declare(orders()))), refused)
	e.want("the ID for other generations", second(e.beginSwitch("s1", "list@v2", "list@v1", false)), refused)
	e.want("a new dependency", e.start("late", waiter("late", true, "placed"), true), emission.IsClosed)

	e.must(e.activateView(op))
	e.must(e.activateView(op))
	e.want("an abort after the activation", e.abortView(op), refused)
	if s := e.wantServing("list@v2"); s.GetOperationId() != "" {
		t.Error(s)
	}
	e.place(placed)
	e.wantWork("list@v1", 2*e.Shards()+1)
	e.wantWork("list@v2", 2*e.Shards()+1)
	e.wantWork("mail", 1)
	e.want("a switch from the former generation", second(e.beginSwitch("s2", "list@v1", "list@v2", false)), refused)

	// The way back is a switch of its own.
	back := e.mustSwitch("back", "list@v2", "list@v1", false)
	if back.GetNumber() <= op.GetNumber() {
		t.Error("the numbers of the operations do not grow:", op.GetNumber(), back.GetNumber())
	}
	e.must(e.prepare(back))
	e.must(e.activateView(back))
	e.wantServing("list@v1")
}

func second[T any](_ T, err error) error { return err }

// checkViewCut lets workers and writers run while the switch looks for the cut.
func checkViewCut(t *testing.T, e *viewCell) {
	e.dependents()
	ctx, writing := t.Context(), make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	granted := map[string][]string{}
	// The pace keeps a Cell over HTTP from using up the ports of the machine.
	const pace = 5 * time.Millisecond
	for i := range 2 {
		wg.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-writing:
					return
				case <-time.After(pace):
				}
				// The version of the contract changes under way, so some fail.
				out, err := e.ReadEmission(ctx, &v.ReadEmissionRequest{})
				if err != nil {
					t.Error(err)
					return
				}
				d := v.CommitDecisionRequest_builder{StreamType: "order", StreamId: fmt.Sprint(i, "-", n), Command: "change", CommandId: fmt.Sprint(i, "-", n), Events: []*v.DecidedEvent{event(paid)},
					Emission: v.EmissionPermit_builder{SourceEpoch: e.epoch, Version: out.GetState().GetVersion(), Rules: emission.Rules(orders())}.Build()}.Build()
				if _, err := e.CommitDecision(ctx, d); err != nil && !emission.IsChanged(err) {
					t.Error(err)
					return
				}
			}
		})
	}
	for _, name := range []string{"list@v1", "list@v2"} {
		for range 2 {
			wg.Go(func() {
				for {
					select {
					case <-writing:
						return
					case <-time.After(pace):
					}
					out, err := e.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: e.contracts[name]}.Build())
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					for _, r := range out.GetGrant().GetRecords() {
						granted[name] = append(granted[name], r.GetPosition())
					}
					mu.Unlock()
					if id := out.GetGrant().GetGrantId(); id != "" {
						if _, err := e.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); err != nil {
							t.Error(err)
							return
						}
					}
				}
			})
		}
	}
	wait := func(n int) {
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(pace) {
			mu.Lock()
			enough := len(granted["list@v1"]) >= n && len(granted["list@v2"]) >= n
			mu.Unlock()
			if enough {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the generations do not go on")
			}
		}
	}
	defer wg.Wait()
	stop := sync.OnceFunc(func() { close(writing) })
	defer stop()
	wait(20)
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(pace) {
		// Nobody works for the Action, which has nothing before the cut to do.
		e.work("mail")
		err := e.prepare(op)
		if err == nil {
			break
		}
		if !emission.IsDraining(err) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	stop()
	wg.Wait()
	var ends []string
	for _, c := range op.GetCut() {
		ends = append(ends, c.GetPosition())
	}
	for j, c := range op.GetLastDependent() {
		if n, ok := e.ComparePositions(c.GetPosition(), ends[j]); c.GetPosition() != "" && (!ok || n > 0) {
			t.Errorf("shard %d: the last dependent event %q is after the cut %q", j, c.GetPosition(), ends[j])
		}
	}
	for _, name := range []string{"list@v1", "list@v2"} {
		seen := map[string]bool{}
		for _, pos := range granted[name] {
			j, err := e.ShardOf(pos)
			e.must(err)
			if n, ok := e.ComparePositions(pos, ends[j]); !ok || n > 0 {
				t.Errorf("%s got %q beyond the cut %q", name, pos, ends[j])
			}
			seen[pos] = true
		}
		for j, end := range ends {
			if end != "" && !seen[end] {
				t.Errorf("%s did not get the last event before the cut of shard %d", name, j)
			}
		}
	}
	e.must(e.activateView(op))
}

func checkViewAbort(t *testing.T, e *viewCell) {
	e.dependents()
	e.place(placed)
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	e.must(e.abortView(op))
	e.must(e.abortView(op))
	e.want("an activation after the abort", e.activateView(op), refused)
	if again, err := e.beginSwitch("s1", "list@v1", "list@v2", false); err != nil || again.GetStage() != v.ViewSwitch_STAGE_ABORTED {
		t.Error("the ID began again:", again, err)
	}
	e.wantServing("list@v1")
	e.place(placed)
	e.wantWork("list@v1", 2)
	e.wantWork("list@v2", 2)
	e.wantWork("mail", 2)
	// It is also possible after the preparation.
	op = e.mustSwitch("s2", "list@v1", "list@v2", false)
	e.must(e.prepare(op))
	e.must(e.abortView(op))
	e.wantServing("list@v1")
}

// checkViewLateStage repeats the stages of an operation during a later one.
func checkViewLateStage(t *testing.T, e *viewCell) {
	e.dependents()
	a := e.mustSwitch("a", "list@v1", "list@v2", false)
	e.must(e.abortView(a))
	b := e.mustSwitch("b", "list@v1", "list@v2", false)
	e.place(paid)
	e.must(e.abortView(a)) // Only its answer comes again.
	e.must(e.prepare(a))
	e.want("the activation of the first", e.activateView(a), refused)
	mixed := v.ViewSwitch_builder{Id: "b", Number: a.GetNumber()}.Build()
	e.want("the number of the first", e.abortView(mixed), refused)
	stale := v.AbortViewSwitchRequest_builder{Stage: v.EmissionStage_builder{SourceEpoch: "other", OperationId: "b", Number: b.GetNumber()}.Build()}.Build()
	e.want("another epoch", second(e.AbortViewSwitch(t.Context(), stale)), emission.IsChanged)
	e.wantWork("list@v1", 0)
	e.read()
	e.want("an event that b keeps closed", e.commit(e.order(orders(), "late", 0, placed)), emission.IsClosed)
	e.must(e.prepare(b))
	e.must(e.activateView(b))
	e.must(e.abortView(a))
	e.wantServing("list@v2")

	// The application's database can know later numbers than a restored Cell.
	out, err := e.BeginViewSwitch(t.Context(), v.BeginViewSwitchRequest_builder{SourceEpoch: e.epoch, OperationId: "c", View: "list", From: "list@v2", To: "list@v1", AfterNumber: 70}.Build())
	if err != nil || out.GetOperation().GetNumber() != 71 {
		t.Error(out, err)
	}
}

// checkViewRebuild replaces a generation whose tables are gone, although an
// Action still has events that need it.
func checkViewRebuild(t *testing.T, e *viewCell) {
	e.dependents()
	e.place(placed)
	e.place(placed)
	op := e.mustSwitch("r1", "list@v1", "list@v2", true)
	e.want("the rebuild before it reached the cut", e.prepare(op), emission.IsDraining)
	for _, stopped := range []string{"mail", "list@v1"} {
		e.wantWork(stopped, 0)
	}
	e.wantWork("list@v2", 2)
	e.must(e.prepare(op))
	e.must(e.activateView(op))
	e.wantWork("mail", 2) // The same events under the same processing ID.
	e.wantWork("list@v1", 0)
	if s := e.wantServing("list@v2"); !slices.Equal(s.GetRetired(), []string{"list@v1"}) {
		t.Error(s)
	}
	e.want("the lost generation", e.start("list@v1", generation("one", "placed", "paid"), false), cellstate.Incompatible)
	e.want("a switch to it", second(e.beginSwitch("s1", "list@v2", "list@v1", false)), refused)

	// An abort leaves everything as it was.
	e.must(e.start("list@v3", generation("three", "placed", "paid"), false))
	op = e.mustSwitch("r2", "list@v2", "list@v3", true)
	e.must(e.abortView(op))
	e.place(placed)
	e.wantWork("list@v2", 1)
	e.wantWork("mail", 1)
}

// checkViewRebuildOtherWork refuses a generation that cannot stand in for the
// lost one.
func checkViewRebuildOtherWork(_ *testing.T, e *viewCell) {
	e.must(e.start("list@v1", generation("one", "placed"), false))
	e.must(e.start("mail", waiter("mail", true, "placed"), false))
	e.place(placed)
	e.must(e.start("list@other", generation("two", "placed", "paid"), false))
	e.must(e.start("list@tail", generation("three", "placed"), true))
	for _, to := range []string{"list@other", "list@tail"} {
		op := e.mustSwitch(to, "list@v1", to, true)
		e.work(to)
		err := e.prepare(op)
		e.want("a rebuild with "+to, err, func(err error) bool { return refused(err) && !emission.IsDraining(err) })
		e.must(e.abortView(op))
	}
	// Without unfinished work any generation will do that applies the events.
	e.work("mail")
	op := e.mustSwitch("done", "list@v1", "list@other", true)
	e.must(e.prepare(op))
	e.must(e.activateView(op))
}

// checkViewUpcaster replaces a generation that gets no more events, because the
// upcaster of its stream has another version. An Action still has some.
func checkViewUpcaster(_ *testing.T, e *viewCell) {
	e.dependents()
	e.place(placed)
	e.work("list@v1")

	converted := orders(func(t *v.EmissionType) { t.SetConversion("v2") })
	change := e.mustBegin("u1", declare(converted))
	e.must(e.activate(change))
	e.read()
	e.must(e.commit(e.order(converted, "converted", 0, placed)))
	upcast := func(id, conversion string) *v.GroupContract {
		g := generation(id, "placed", "paid")
		g.GetHandlers()[0].SetConversion(conversion)
		return g
	}
	e.must(e.start("list@v3", upcast("three", "v2"), false))
	e.must(e.start("list@v4", upcast("four", "v3"), false))
	e.work("list@v3")

	never := func(err error) bool { return refused(err) && !emission.IsDraining(err) }
	op := e.mustSwitch("s1", "list@v1", "list@v3", false)
	e.want("a switch from a generation that cannot go on", e.prepare(op), never)
	e.must(e.abortView(op))
	op = e.mustSwitch("s2", "list@v1", "list@v4", true)
	e.work("list@v4")
	e.want("a rebuild with a version that the Cell does not have", e.prepare(op), never)
	e.must(e.abortView(op))

	op = e.mustSwitch("s3", "list@v1", "list@v3", true)
	e.work("list@v3")
	e.must(e.prepare(op))
	e.must(e.activateView(op))
	e.wantWork("mail", 2)
}

func checkViewRetire(t *testing.T, e *viewCell) {
	e.must(e.start("list@v1", generation("one", "placed", "paid"), false))
	e.must(e.start("stock", waiter("stock", false, "paid"), false))
	e.place(paid)
	e.must(e.start("list@v2", generation("two", "placed", "paid"), true))
	retire := func(name string) error {
		_, err := e.RetireView(t.Context(), v.RetireViewRequest_builder{SourceEpoch: e.epoch, View: "list", Subscriber: name}.Build())
		return err
	}
	e.want("the serving generation", retire("list@v1"), refused)
	e.want("a generation that never started", retire("list@v9"), code(connect.CodeNotFound))
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	e.want("a generation in a switch", retire("list@v2"), emission.IsClosed)
	e.work("list@v1")
	e.must(e.prepare(op))
	e.must(e.activateView(op))
	e.want("evidence that an Action still needs", retire("list@v1"), refused)
	e.work("stock")
	e.must(retire("list@v1"))
	e.must(retire("list@v1"))
	e.place(paid)
	e.wantWork("list@v1", 0)
	e.wantWork("list@v2", 1)
	e.want("a retired generation", e.start("list@v1", generation("one", "placed", "paid"), false), cellstate.Incompatible)
	e.want("another View", retire("cart@v1"), code(connect.CodeInvalidArgument))
}

func checkRestoredOmission(t *testing.T, e *viewCell) {
	one, two := generation("one", "paid"), generation("two", "paid")
	one.SetSkipLedger("skips")
	two.SetSkipLedger("skips")
	e.must(e.start("list@v1", one, false))
	e.must(e.start("mail", waiter("mail", true, "paid"), false))
	e.place(paid)
	grant := e.pull("list@v1").GetGrant()
	pos := grant.GetRecords()[0].GetPosition()
	restore := func(name string, g *v.GroupContract) error {
		_, err := e.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{
			Subscriber: name, Contract: g, RestoredOmissions: []string{pos},
		}.Build())
		return err
	}
	if err := restore("list@v1", one); !refused(err) {
		t.Errorf("restore while mail needs the event: %v", err)
	}
	e.must(restore("list@v2", two))
	_, err := e.beginSwitch("s1", "list@v1", "list@v2", false)
	e.want("publish while mail needs the event", err, refused)
	e.work("mail")
	e.must(restore("list@v1", one))
	e.mustSwitch("s2", "list@v1", "list@v2", false)
}

// checkSkipLedger gives generations a skip ledger, another one or none. From
// the first public generation with one, only the same ledger can follow.
func checkSkipLedger(t *testing.T, e *viewCell) {
	in := func(id, ledger string) *v.GroupContract {
		g := generation(id, "paid")
		g.SetSkipLedger(ledger)
		return g
	}
	e.must(e.start("list@v1", in("one", ""), false))
	e.must(e.start("list@v2", in("two", "skips"), false))
	e.must(e.start("list@v3", in("three", "other"), false))
	op := e.mustSwitch("adopt", "list@v1", "list@v2", false)
	e.must(e.prepare(op))
	e.must(e.activateView(op))

	e.want("a new generation with another ledger", e.start("list@v4", in("four", "other"), false), cellstate.Incompatible)
	e.want("a new generation at the end with another ledger", e.start("list@v4", in("four", "other"), true), cellstate.Incompatible)
	e.want("a new generation without the ledger", e.start("list@v4", in("four", ""), false), cellstate.Incompatible)
	e.must(e.start("list@v4", in("four", "skips"), false))
	// The generations from before go on until they retire.
	e.must(e.start("list@v1", in("one", ""), false))
	e.must(e.start("list@v3", in("three", "other"), false))
	for i, to := range []string{"list@v1", "list@v3"} {
		for _, rebuild := range []bool{false, true} {
			_, err := e.beginSwitch(fmt.Sprint("swap", i, rebuild), "list@v2", to, rebuild)
			e.want("a switch to "+to, err, refused)
		}
	}
	e.mustSwitch("same", "list@v2", "list@v4", false)
}

func checkViewOmission(t *testing.T, e *viewCell) {
	e.dependents()
	e.place(paid)
	grant := e.pull("list@v1").GetGrant()
	pos := grant.GetRecords()[0].GetPosition()
	_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "list@v1", GrantId: grant.GetGrantId()}.Build())
	e.must(err)
	reserveAs := func(id, name, generation string) (v.ViewOmission_Stage, error) {
		out, err := e.ReserveOmission(t.Context(), v.ReserveOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: id, Subscriber: name, Generation: generation, Position: pos}.Build())
		return out.GetOmission().GetStage(), err
	}
	release := func(id string, completed bool) error {
		_, err := e.ReleaseOmission(t.Context(), v.ReleaseOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: id, Subscriber: "list@v1", Generation: "one", Position: pos, Completed: completed}.Build())
		return err
	}
	reserve := func(id string, want v.ViewOmission_Stage) {
		t.Helper()
		if got, err := reserveAs(id, "list@v1", "one"); err != nil || got != want {
			t.Errorf("the reservation %s = %v, %v; want %v", id, got, err, want)
		}
	}
	e.want("an event that Actions still need", second(reserveAs("o1", "list@v1", "one")), refused)
	e.work("mail")
	e.work("stock")
	e.want("a generation under construction", second(reserveAs("o1", "list@v2", "two")), refused)
	e.want("another generation of that name", second(reserveAs("o1", "list@v1", "other")), refused)
	e.want("the end of what never began", release("o1", true), refused)

	reserve("o1", v.ViewOmission_STAGE_RESERVED)
	reserve("o1", v.ViewOmission_STAGE_RESERVED)
	e.want("a switch during an omission", second(e.beginSwitch("s1", "list@v1", "list@v2", false)), emission.IsClosed)
	e.want("a rebuild during an omission", second(e.beginSwitch("s1", "list@v1", "list@v2", true)), emission.IsClosed)
	e.want("a dependency during an omission", e.start("late", waiter("late", true, "paid"), false), emission.IsClosed)
	e.want("the ID for another event", second(e.ReserveOmission(t.Context(), v.ReserveOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: "o1", Subscriber: "list@v2", Generation: "two", Position: pos}.Build())), refused)
	e.must(release("o1", false))
	e.must(release("o1", false))
	e.want("a completion after the abort", release("o1", true), refused)
	reserve("o1", v.ViewOmission_STAGE_ABORTED) // A late call begins nothing.
	e.must(release("o0", false))
	reserve("o0", v.ViewOmission_STAGE_ABORTED)
	e.must(e.abortView(e.mustSwitch("s1", "list@v1", "list@v2", false)))

	op := e.mustSwitch("s2", "list@v1", "list@v2", false)
	e.want("an omission during a switch", second(reserveAs("o2", "list@v1", "one")), emission.IsClosed)
	e.must(e.abortView(op))
	reserve("o2", v.ViewOmission_STAGE_RESERVED)
	e.must(release("o2", true))
	e.must(release("o2", true))
	e.want("an abort after the completion", release("o2", false), refused)
	reserve("o2", v.ViewOmission_STAGE_COMPLETED)
	e.want("a dependency on the omitted event", e.start("late", waiter("late", true, "paid"), false), cellstate.Incompatible)
	e.must(e.start("late", waiter("late", true, "paid"), true))

	// The other generation has applied the event. The omission of this one is
	// still there when it serves again.
	over := func(id, from, to string) {
		t.Helper()
		op := e.mustSwitch(id, from, to, false)
		e.work("list@v1")
		e.work("list@v2")
		e.must(e.prepare(op))
		e.must(e.activateView(op))
	}
	over("s3", "list@v1", "list@v2")
	e.must(e.start("audit", waiter("audit", true, "paid"), false))
	e.work("audit")
	over("s4", "list@v2", "list@v1")
	e.want("a dependency on the omitted event after a way back", e.start("later", waiter("later", true, "paid"), false), cellstate.Incompatible)
	e.must(e.start("later", waiter("later", true, "paid"), true))
}

// checkViewWaiting parks an event that waits. It is no failure, whatever the
// limits of the retries say.
func checkViewWaiting(t *testing.T, e *viewCell) {
	e.dependents()
	e.place(placed)
	grant := e.pull("mail").GetGrant()
	pos := grant.GetRecords()[0].GetPosition()
	for check := 1; check <= 3; check++ {
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: grant.GetGrantId(), MaxRetries: new(uint32(0)), MaxBackoffMillis: 1,
			Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: pos, Error: "list", Waiting: true}.Build()}}.Build())
		e.must(err)
		parked, err := e.ListParked(t.Context(), v.ListParkedRequest_builder{Subscriber: "mail"}.Build())
		if err != nil || len(parked.GetStreams()) != 1 {
			t.Fatal(parked, err)
		}
		if f := parked.GetStreams()[0]; !f.GetWaiting() || f.GetFailures() != 0 || f.GetError() != "list" || f.GetRetryMicros() == 0 || f.GetCountedMicros() != 0 {
			t.Error("the waiting event is", f)
		}
		if out, err := e.ReadFailure(t.Context(), v.ReadFailureRequest_builder{Subscriber: "mail"}.Build()); err != nil || out.HasFailure() {
			t.Error("waiting is a failure:", out, err)
		}
		// Another stream does not wait for this one.
		e.place(placed)
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(2 * time.Millisecond) {
			grant = e.pull("mail").GetGrant()
			if n := len(grant.GetRecords()); n > 0 && grant.GetRecords()[0].GetPosition() == pos {
				break
			}
			if grant.GetGrantId() != "" {
				_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: grant.GetGrantId()}.Build())
				e.must(err)
			}
			if time.Now().After(deadline) {
				t.Fatal("the waiting event does not come again")
			}
		}
	}
	// From now on it fails, and the first failure is one too many.
	_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: grant.GetGrantId(), MaxRetries: new(uint32(0)),
		Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: pos, Error: "broken"}.Build()}}.Build())
	e.must(err)
	if out, err := e.ReadFailure(t.Context(), v.ReadFailureRequest_builder{Subscriber: "mail"}.Build()); err != nil || out.GetFailure().GetFailures() != 1 || out.GetFailure().GetRetryMicros() != 0 ||
		out.GetFailure().GetCountedMicros() != out.GetFailure().GetSinceMicros() {
		t.Error("the failure is", out, err)
	}
}
