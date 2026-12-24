package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/gauges"
	"github.com/mashiro/urdr/urdrtest"
)

func TestFixedGroupRegistration(t *testing.T) {
	a := urdr.New(urdrtest.NewCluster())
	s := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
	action := urdr.NewAction(a, "notices")
	fn := func(context.Context, urdr.ActionContext, *task.Created) error {
		return urdr.Skip(errors.New("failed"))
	}
	urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", fn)
	event := urdr.Envelope[*task.TaskEvent]{Position: "p", Event: task.Created_builder{Title: "one"}.TaskEvent()}
	if got := urdrtest.React(t, action, s, event); got.Err == nil || got.Skipped != "" {
		t.Fatal("a required action cannot skip")
	}
	view := urdr.NewView(a, "list")
	observe := func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil }
	urdr.Observe(view, s, observe)
	for name, misuse := range map[string]func(){
		"duplicate stream": func() { urdr.Observe(view, s, observe) },
		"duplicate ID":     func() { urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", fn) },
		"empty ID":         func() { urdr.On(action, s, (*task.TaskEvent).GetCreated, "", fn) },
		"invalid case":     func() { urdr.On(action, s, func(*task.TaskEvent) *task.Created { return nil }, "bad", fn) },
		"copy":             func() { urdr.NewView(a, "copy", urdr.WithStart(urdr.FromReactor("list"))) },
		"give up":          func() { urdr.NewView(a, "cannot-give-up", urdr.WithGiveUpAfter(time.Minute)) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("registration succeeded")
				}
			}()
			misuse()
		})
	}
}

func TestRunIsolatesIncompatibleGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cell := urdrtest.NewCluster()
	makeApp := func(rev int) *urdr.App {
		a := urdr.New(cell)
		stream := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
		view := urdr.NewView(a, "changed", urdr.WithHandlerVersion(rev))
		urdr.Observe(view, stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
		return a
	}
	if err := makeApp(1).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	app := makeApp(2)
	if err := app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("revision change returned %v", err)
	}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "other")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	ok := urdr.NewView(app, "unchanged")
	urdr.Observe(ok, stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
	out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "1", Title: "first"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	if err := ok.Await(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
}

// An event decides the items, so no value may stop the process, and no two
// may share a key.
func TestItemEffectTakesAnyItem(t *testing.T) {
	a := urdr.New(urdrtest.NewCluster())
	s := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
	action := urdr.NewAction(a, "notices")
	keys := func(a urdr.ActionContext) map[string]string {
		out := map[string]string{"effect": a.Effect("notice")}
		for _, item := range []string{"", "a", "\x00", "a\x00", "\xff", strings.Repeat("x", 513), strings.Repeat("x", 514)} {
			out[fmt.Sprintf("item %.8q of %d bytes", item, len(item))] = a.ItemEffect("notice", item)
		}
		return out
	}
	var got []map[string]string
	urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", func(_ context.Context, a urdr.ActionContext, _ *task.Created) error {
		got = append(got, keys(a))
		return nil
	})
	for range 2 {
		event := urdr.Envelope[*task.TaskEvent]{Position: "p", Event: task.Created_builder{Title: "one"}.TaskEvent()}
		if r := urdrtest.React(t, action, s, event); r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	seen := map[string]string{}
	for what, key := range got[0] {
		if got[1][what] != key {
			t.Errorf("the key of %s changed on a retry", what)
		}
		if other, ok := seen[key]; ok {
			t.Errorf("%s and %s share a key", what, other)
		}
		seen[key] = what
	}
	// Destinations keep these keys, so a release must not change them.
	if got[0]["effect"] != "d4cd9f2a-a7fe-5bf4-ada2-25139c4a6872" || got[0][`item "a" of 1 bytes`] != "b55694d6-9ee0-5529-8c3b-56944ba127ac" {
		t.Errorf("the keys changed: %v", got[0])
	}
}

func TestEffectNamesTheMissingPosition(t *testing.T) {
	a := urdr.New(urdrtest.NewCluster())
	s := urdr.NewStream[tasks.Task, *task.TaskEvent](a, "task")
	action := urdr.NewAction(a, "notices")
	urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", func(_ context.Context, a urdr.ActionContext, _ *task.Created) error {
		a.Effect("notice")
		return nil
	})
	for want, call := range map[string]func(){
		"Envelope.Position": func() {
			urdrtest.React(t, action, s, urdr.Envelope[*task.TaskEvent]{Event: task.Created_builder{Title: "one"}.TaskEvent()})
		},
		"urdrtest.React": func() { urdr.ActionContext{ID: "one"}.Effect("notice") },
	} {
		func() {
			defer func() {
				if msg := fmt.Sprint(recover()); !strings.Contains(msg, want) {
					t.Errorf("the panic is %q, want it to name %s", msg, want)
				}
			}()
			call()
		}()
	}
}

// cells runs a test on a Cell used directly and over HTTP.
func cells(t *testing.T, test func(t *testing.T, cell urdr.Cell)) {
	t.Run("direct", func(t *testing.T) { test(t, urdrtest.NewCluster()) })
	t.Run("http", func(t *testing.T) {
		srv := httptest.NewServer(cluster.Handler(urdrtest.NewCluster()))
		t.Cleanup(srv.Close)
		cell, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
		if err != nil {
			t.Fatal(err)
		}
		test(t, cell)
	})
}

type taskStream = urdr.Stream[tasks.Task, *task.TaskEvent]

func taskApp(cell urdr.Cell) (*urdr.App, *taskStream) {
	app := urdr.New(cell)
	return app, urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
}

func observeNothing(target urdr.Observer, s *taskStream) {
	urdr.Observe(target, s, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
}

func createTask(t *testing.T, s *taskStream) string {
	t.Helper()
	create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
	out, err := create.Execute(t.Context(), task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return out.Token
}

func wantRefused(t *testing.T, what string, err error, texts ...string) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("%s: Err = %v, want FailedPrecondition", what, err)
	}
	for _, text := range texts {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("%s: Err = %v, want it to name %s", what, err, text)
		}
	}
}

// A Reactor under the name of a fixed group stops alone, with the reactors
// that would take its place from it.
func TestRunIsolatesReactorNamedLikeAGroup(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		old, s := taskApp(cell)
		observeNothing(urdr.NewView(old, "x"), s)
		observeNothing(urdr.NewReactor(old, "running", urdr.WithStart(urdr.FromReactor("x"))), s)
		if err := old.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		app, s := taskApp(cell)
		x := urdr.NewReactor(app, "x")
		observeNothing(x, s)
		// It has a position of its own and needs its source no more.
		running := urdr.NewReactor(app, "running", urdr.WithStart(urdr.FromReactor("x")))
		observeNothing(running, s)
		// The View's position says nothing about what this Reactor "x" did.
		heir := urdr.NewReactor(app, "heir", urdr.WithStart(urdr.FromReactor("x")))
		observeNothing(heir, s)
		third := urdr.NewReactor(app, "third", urdr.WithStart(urdr.FromReactor("heir")))
		observeNothing(third, s)
		healthy := urdr.NewView(app, "healthy")
		observeNothing(healthy, s)
		token := createTask(t, s)
		if err := app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("Migrate = %v, want FailedPrecondition", err)
		}
		urdrtest.Run(t, app)
		if err := healthy.Await(ctx, token); err != nil {
			t.Fatal("the healthy View does not run:", err)
		}
		if err := running.Await(ctx, token); err != nil {
			t.Fatal("the reactor that had started does not run:", err)
		}
		wantRefused(t, "x", x.Err(), `"x"`, "View")
		wantRefused(t, "heir", heir.Err(), `"x"`)
		wantRefused(t, "third", third.Err(), `"heir"`)
		if err := errors.Join(healthy.Err(), running.Err()); err != nil {
			t.Error(err)
		}
	})
}

// A group that the Cell refuses never starts, so waiting for its position
// would hold up everything else.
func TestRunRefusesACopyOfARefusedGroup(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		notify := func(app *urdr.App, s *taskStream, name string) *urdr.Action {
			action := urdr.NewAction(app, name)
			urdr.On(action, s, (*task.TaskEvent).GetCreated, "mail", func(context.Context, urdr.ActionContext, *task.Created) error { return nil })
			return action
		}
		old, s := taskApp(cell)
		notify(old, s, "owner")
		if err := old.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		app, s := taskApp(cell)
		thief := notify(app, s, "thief")
		heir := urdr.NewReactor(app, "heir", urdr.WithStart(urdr.FromReactor("thief")))
		observeNothing(heir, s)
		healthy := urdr.NewView(app, "healthy")
		observeNothing(healthy, s)
		token := createTask(t, s)
		urdrtest.Run(t, app)
		if err := healthy.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, "thief", thief.Err(), `"mail"`, `"owner"`)
		wantRefused(t, "heir", heir.Err(), `"thief"`)
	})
}

// A source that another process has yet to start is worth waiting for.
func TestRunWaitsForASourceBesideARefusedReactor(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		old, s := taskApp(cell)
		observeNothing(urdr.NewView(old, "x"), s)
		if err := old.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		app, s := taskApp(cell)
		heir := urdr.NewReactor(app, "heir", urdr.WithStart(urdr.FromReactor("late")))
		observeNothing(heir, s)
		x := urdr.NewReactor(app, "x")
		observeNothing(x, s)
		token := createTask(t, s)
		urdrtest.Run(t, app)
		other, s := taskApp(cell)
		observeNothing(urdr.NewReactor(other, "late"), s)
		if err := other.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := heir.Await(ctx, token); err != nil {
			t.Fatal("the reactor gave up on its source:", err, heir.Err())
		}
		wantRefused(t, "x", x.Err(), `"x"`)
	})
}

// The error says what to compare, without a look at the database.
func TestContractMismatchNamesTheDifference(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx := t.Context()
		old, s := taskApp(cell)
		observeNothing(urdr.NewView(old, "list"), s)
		if err := old.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		for want, register := range map[string]func(*urdr.App, *taskStream){
			"revision": func(a *urdr.App, s *taskStream) {
				observeNothing(urdr.NewView(a, "list", urdr.WithHandlerVersion(2)), s)
			},
			"order": func(a *urdr.App, s *taskStream) { observeNothing(urdr.NewView(a, "list", urdr.WithMaxParked(0)), s) },
			"batch": func(a *urdr.App, s *taskStream) {
				urdr.ObserveBatch(urdr.NewView(a, "list"), s, func(context.Context, []urdr.Delivery[*task.TaskEvent]) error { return nil })
			},
			"renamed": func(a *urdr.App, s *taskStream) {
				urdr.ObserveTo(urdr.NewView(a, "list"), s, (*task.TaskEvent).GetCreated,
					func(context.Context, urdr.Delivery[*task.TaskEvent], *task.Created) error { return nil })
			},
			"Action": func(a *urdr.App, s *taskStream) {
				urdr.On(urdr.NewAction(a, "list"), s, (*task.TaskEvent).GetCreated, "list", func(context.Context, urdr.ActionContext, *task.Created) error { return nil })
			},
			"Reactor": func(a *urdr.App, s *taskStream) { observeNothing(urdr.NewReactor(a, "list"), s) },
		} {
			app, s := taskApp(cell)
			register(app, s)
			wantRefused(t, want, app.Migrate(ctx), `"list"`, want)
		}
		empty, _ := taskApp(cell)
		urdr.NewView(empty, "forgotten")
		if err := empty.Migrate(ctx); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), `"forgotten"`) {
			t.Errorf("Migrate without a handler = %v, want InvalidArgument naming the View", err)
		}
	})
}

// Only an operator can repair a damaged contract. The rest must not wait.
func TestRunIsolatesADamagedContract(t *testing.T) {
	for name, damage := range map[string]*v.StateChange{
		"unreadable": v.StateChange_builder{Key: cellstate.ContractKey("broken"), Value: []byte("corrupt"), IfVersion: cellstate.Any}.Build(),
		"missing":    cellstate.Delete(cellstate.ContractKey("broken"), cellstate.Any),
	} {
		t.Run(name, func(t *testing.T) { runBesideADamagedContract(t, damage) })
	}
}

func runBesideADamagedContract(t *testing.T, damage *v.StateChange) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		app, s := taskApp(cell)
		broken, healthy := urdr.NewView(app, "broken"), urdr.NewView(app, "healthy")
		observeNothing(broken, s)
		observeNothing(healthy, s)
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		if err := cellstate.Apply(ctx, cell, 0, damage); err != nil {
			t.Fatal(err)
		}
		token := createTask(t, s)
		urdrtest.Run(t, app)
		if err := healthy.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
		if err := broken.Err(); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("Err = %v, want DataLoss", err)
		}
	})
}

// An alert has to see a group that never pulls.
func TestRefusedGroupIsReportedStopped(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cell := urdrtest.NewCluster()
	old, s := taskApp(cell)
	observeNothing(urdr.NewView(old, "list"), s)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	reader := sdkmetric.NewManualReader()
	app := urdr.New(cell, urdr.WithExtensions(func(x *urdr.Extender) {
		x.MeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	}))
	s = urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	observeNothing(urdr.NewView(app, "list", urdr.WithHandlerVersion(2)), s)
	healthy := urdr.NewView(app, "healthy")
	observeNothing(healthy, s)
	token := createTask(t, s)
	urdrtest.Run(t, app)
	if err := healthy.Await(ctx, token); err != nil {
		t.Fatal(err)
	}
	got := gauges.ByReactor(t, reader, "urdr.stopped")
	if want := map[string]int64{"list": 1, "healthy": 0}; !maps.Equal(got, want) {
		t.Errorf("urdr.stopped = %v, want %v", got, want)
	}
}

// startRecorder keeps every registration that an App asks for.
type startRecorder struct {
	urdr.Cell
	calls chan string
}

func (c startRecorder) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	out, err := c.Cell.StartSubscriber(ctx, r)
	call := r.GetSubscriber()
	if n := r.GetHandlerVersion(); n > 0 {
		call += fmt.Sprintf("@%d", n)
	}
	if err != nil {
		call += " failed"
	}
	c.calls <- call
	return out, err
}

func (c startRecorder) want(t *testing.T, calls ...string) {
	t.Helper()
	got := make([]string, len(calls))
	for i := range got {
		select {
		case got[i] = <-c.calls:
		case <-t.Context().Done():
			t.Fatalf("calls = %v, want %v", got[:i], calls)
		}
	}
	if !slices.Equal(got, calls) {
		t.Fatalf("calls = %v, want %v", got, calls)
	}
}

// While Run waits for a source of another process, it gives the others their
// place, once and without a new version. That one could move a source on before
// its position is copied.
func TestRunPlacesTheOthersWhileOneWaits(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		c := startRecorder{cell, make(chan string, 64)}
		app, s := taskApp(c)
		reactor := func(name, from string, opts ...urdr.ReactorOption) *urdr.Reactor {
			if from != "" {
				opts = append(opts, urdr.WithStart(urdr.FromReactor(from)))
			}
			r := urdr.NewReactor(app, name, opts...)
			observeNothing(r, s)
			return r
		}
		version := urdr.WithHandlerVersion(2)
		reactor("elsewhere", "")
		list := urdr.NewView(app, "list")
		observeNothing(list, s)
		a, heir := reactor("a", "", version), reactor("heir", "a", version)
		late, end := reactor("late", "elsewhere", version), reactor("end", "late")
		token := createTask(t, s)
		urdrtest.Run(t, app, urdr.Only(list, a, heir, late, end))
		c.want(t, "a", "heir", "late failed", "end failed", "list")
		c.want(t, "late failed", "end failed")
		if _, err := cell.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "elsewhere"}.Build()); err != nil {
			t.Fatal(err)
		}
		for call := range c.calls {
			if call == "late" {
				break
			}
			if call != "late failed" && call != "end failed" {
				t.Fatal("a retry repeats", call)
			}
		}
		c.want(t, "end", "a@2", "heir@2", "late@2")
		for _, r := range []*urdr.Reactor{a, heir, late, end} {
			if err := r.Await(ctx, token); err != nil {
				t.Error(err)
			}
		}
		if n := len(c.calls); n != 0 {
			t.Errorf("%d more calls, first %s", n, <-c.calls)
		}

		// Migrate has nothing to wait for and asks once, or twice for a version.
		next, s := taskApp(c)
		observeNothing(urdr.NewView(next, "list"), s)
		observeNothing(urdr.NewReactor(next, "elsewhere"), s)
		observeNothing(urdr.NewReactor(next, "late", version, urdr.WithStart(urdr.FromReactor("elsewhere"))), s)
		observeNothing(urdr.NewReactor(next, "alone", version), s)
		if err := next.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		c.want(t, "elsewhere", "late", "list", "late@2", "alone@2")
	})
}

// Separate programs migrate one after the other. A failed one still leaves what
// the next one needs.
func TestMigratePlacesTheOthersWhileOneWaits(t *testing.T) {
	cells(t, func(t *testing.T, cell urdr.Cell) {
		ctx := t.Context()
		migrate := func(name, from string) error {
			app, s := taskApp(cell)
			observeNothing(urdr.NewReactor(app, name), s)
			observeNothing(urdr.NewReactor(app, "from-"+from, urdr.WithStart(urdr.FromReactor(from))), s)
			return app.Migrate(ctx)
		}
		app, s := taskApp(cell)
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		createTask(t, s)
		if err := migrate("a", "b"); connect.CodeOf(err) != connect.CodeFailedPrecondition || cellstate.Incompatible(err) {
			t.Fatalf("Migrate before its source = %v", err)
		}
		for _, names := range [][2]string{{"b", "a"}, {"a", "b"}} {
			if err := migrate(names[0], names[1]); err != nil {
				t.Fatal(names, err)
			}
		}
	})
}

// clearedCell answers a worker as a Cell does whose healthy shards have nothing
// to deliver while another shard waits for a registration.
type clearedCell struct {
	*urdrtest.Cluster
	idle, starts atomic.Int64
}

func (c *clearedCell) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	c.starts.Add(1)
	return c.Cluster.StartSubscriber(ctx, r)
}

func (c *clearedCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := c.Cluster.PullDelivery(ctx, r)
	if err != nil || d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
		return d, err
	}
	c.idle.Add(1)
	if r.GetContractId() == "" {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has no position on a shard", r.GetSubscriber())
	}
	d.SetSuperseded(true)
	return d, nil
}

// logged counts the lines that a slog.TextHandler writes.
type logged struct{ lines atomic.Int64 }

func (l *logged) Write(p []byte) (int, error) {
	l.lines.Add(1)
	return len(p), nil
}

// A lane that waits for its registration must not hold back the other shards,
// and asking again must neither spin, fill the log nor register the subscriber.
func TestClearedLaneDoesNotDelayOtherShards(t *testing.T) {
	const longestRetry = 120 * time.Millisecond
	for kind, register := range map[string]func(*urdr.App, *taskStream, func()){
		"view": func(app *urdr.App, s *taskStream, got func()) {
			urdr.Observe(urdr.NewView(app, "list", urdr.WithWorkers(1)), s, func(context.Context, urdr.Delivery[*task.TaskEvent]) error {
				got()
				return nil
			})
		},
		"action": func(app *urdr.App, s *taskStream, got func()) {
			urdr.On(urdr.NewAction(app, "list", urdr.WithWorkers(1)), s, (*task.TaskEvent).GetCreated, "got", func(context.Context, urdr.ActionContext, *task.Created) error {
				got()
				return nil
			})
		},
		"reactor": func(app *urdr.App, s *taskStream, got func()) {
			urdr.Observe(urdr.NewReactor(app, "list", urdr.WithWorkers(1)), s, func(context.Context, urdr.Delivery[*task.TaskEvent]) error {
				got()
				return nil
			})
		},
	} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log logged
				previous := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
				t.Cleanup(func() { slog.SetDefault(previous) })

				cell := &clearedCell{Cluster: urdrtest.NewCluster()}
				app, s := taskApp(cell)
				delivered := make(chan time.Time, 1)
				register(app, s, func() { delivered <- time.Now() })
				create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
				began := time.Now()
				urdrtest.Run(t, app)

				time.Sleep(time.Minute)
				synctest.Wait()
				if got, most := cell.idle.Load(), int64(time.Minute/longestRetry)+5; got > most {
					t.Errorf("an idle worker asked %d times in a minute, want at most %d", got, most)
				}
				for i := range 100 {
					// Write at different points of the wait.
					time.Sleep(200*time.Millisecond + time.Duration(i)*7*time.Millisecond)
					written := time.Now()
					if _, err := create.Execute(t.Context(), task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build()); err != nil {
						t.Fatal(err)
					}
					if late := (<-delivered).Sub(written); late > longestRetry {
						t.Errorf("event %d came after %v, want at most %v", i, late, longestRetry)
					}
				}
				synctest.Wait()
				if got, most := log.lines.Load(), int64(time.Since(began)/(10*time.Second))+1; got == 0 || got > most {
					t.Errorf("the worker logged %d lines, want 1 to %d", got, most)
				}
				if got := cell.starts.Load(); got != 1 {
					t.Errorf("%d registrations, want the one of the start", got)
				}
			})
		})
	}
}

// pullCounter counts the pulls that a Cell refuses to another handler version.
type pullCounter struct {
	*urdrtest.Cluster
	superseded atomic.Int64
}

func (c *pullCounter) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := c.Cluster.PullDelivery(ctx, r)
	if d.GetSuperseded() {
		c.superseded.Add(1)
	}
	return d, err
}

// The former release asks once a second whether the group returned to it, after
// an operator started another handler version or a change gave the group away.
func TestSupersededReactorAsksOnceASecond(t *testing.T) {
	for name, tc := range map[string]struct {
		group func(app *urdr.App, s *taskStream, version int) urdr.Follower
		take  func(ctx context.Context, app *urdr.App, group urdr.Follower) error
	}{
		"handler version": {
			group: func(app *urdr.App, s *taskStream, version int) urdr.Follower {
				r := urdr.NewReactor(app, "mail", urdr.WithWorkers(1), urdr.WithHandlerVersion(version))
				observeNothing(r, s)
				return r
			},
			take: func(ctx context.Context, app *urdr.App, _ urdr.Follower) error { return app.Migrate(ctx) },
		},
		"change of owner": {
			group: func(app *urdr.App, s *taskStream, version int) urdr.Follower {
				g := urdr.NewAction(app, "mail", urdr.WithWorkers(1), urdr.WithHandlerVersion(version))
				urdr.On(g, s, (*task.TaskEvent).GetCreated, "mail", func(context.Context, urdr.ActionContext, *task.Created) error { return nil })
				return g
			},
			take: func(ctx context.Context, app *urdr.App, group urdr.Follower) error {
				change, err := app.BeginEmissionChange(ctx, "take", urdr.WithReplace(group))
				if err != nil {
					return err
				}
				return change.Complete(ctx)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cell := &pullCounter{Cluster: urdrtest.NewCluster()}
				release := func(version int) (*urdr.App, urdr.Follower) {
					app, s := taskApp(cell)
					return app, tc.group(app, s, version)
				}
				former, _ := release(1)
				if err := former.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				urdrtest.Run(t, former)
				time.Sleep(time.Minute)
				latter, group := release(2)
				if err := tc.take(t.Context(), latter, group); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				if got := cell.superseded.Load(); got < 59 || got > 61 {
					t.Errorf("the former release asked %d times in a minute, want once a second", got)
				}
			})
		})
	}
}
