package foundationdb_test

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/gauges"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/urdrtest"
)

type interrupted struct {
	urdr.Cell
	before   func()
	attempts int
}

func (c *interrupted) CommitDecision(ctx context.Context, req *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	c.attempts++
	if c.before != nil {
		c.before()
		c.before = nil
	}
	out, err := c.Cell.CommitDecision(ctx, req)
	if err == nil && c.attempts == 2 {
		return nil, connect.NewError(connect.CodeUnavailable, "lost reply")
	}
	return out, err
}

func TestMaxGrantAge(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func(age time.Duration) urdr.Cell {
		c, err := foundationdb.OpenDomain("/tmp/4500.cluster", "public-grant", "public-grant", 1,
			foundationdb.WithMaxGrantAge(age))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	capped, unlimited := open(time.Nanosecond), open(0)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(capped), "task")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	result, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "one", Title: "first"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p, err := pullGrant(ctx, capped, "reader")
	if err != nil || p.GetGrantId() == "" || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != tokens.End(t, result.Token) {
		t.Fatalf("Pull = %v, %v", p, err)
	}
	if p.GetMaxAgeMillis() != 1 {
		t.Fatalf("grant age = %d ms, want the minimum advertised 1 ms", p.GetMaxAgeMillis())
	}
	req := v.RenewGrantRequest_builder{Subscriber: "reader", GrantId: p.GetGrantId()}.Build()
	if _, err := capped.RenewGrant(ctx, req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("renew past the cap = %v, want Aborted", err)
	}
	// The same grant is still current and its lease has not expired.
	if renewed, err := unlimited.RenewGrant(ctx, req); err != nil || renewed.GetGrantId() != p.GetGrantId() {
		t.Fatalf("renew without a cap = %v, %v", renewed, err)
	}
}

func TestHaltedSubscriberProgress(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	const file, domain = "/tmp/4500.cluster", "halted-progress"
	c, err := foundationdb.OpenDomain(file, domain, domain, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt just one shard. Audit replaces the damaged lane with a halt.
	db, err := fdb.OpenDatabase(file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(tuple.Tuple{[]byte(domain), 0, "lane", "broken"}, []byte("corrupt"))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := foundationdb.Audit(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := pullGrant(ctx, c, "broken"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Pull = %v, want DataLoss", err)
	}
	ps, err := c.SubscriberProgress(ctx, []string{"broken", "healthy"})
	if err != nil || len(ps) != 2 {
		t.Fatalf("SubscriberProgress = %+v, %v", ps, err)
	}
	if p := ps[0]; p.Name != "broken" || !p.Stopped || connect.CodeOf(p.Err) != connect.CodeDataLoss {
		t.Fatalf("halted subscriber = %+v, want Stopped and DataLoss", p)
	}
	if p := ps[1]; p.Name != "healthy" || p.Stopped || p.Err != nil {
		t.Fatalf("unaffected subscriber = %+v", p)
	}
}

// stoppedCell is the Cell of a process that stops before it extends the contract.
type stoppedCell struct{ urdr.Cell }

func (stoppedCell) ExtendEmission(context.Context, *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	return nil, connect.NewError(connect.CodeCanceled, "the process stops")
}

// A damaged lane of required processing leaves its owner in doubt. That keeps
// the contract from relying on it, and nothing else from running.
func TestHaltedLaneOfRequiredProcessing(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			want := func(code connect.Code, err error) {
				t.Helper()
				if err == nil || connect.CodeOf(err) != code {
					t.Errorf("got %v, want %v", err, code)
				}
			}
			domain := rand.Text()
			c, err := foundationdb.OpenDomain(file, domain, domain, 2)
			must(err)
			cell := urdr.Cell(c)
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(c))
				defer srv.Close()
				cell, err = urdr.Connect(ctx, srv.URL, srv.Client())
				must(err)
			}
			db, err := fdb.OpenDatabase(file)
			must(err)
			damage := func(subscriber string) {
				t.Helper()
				_, err := db.Transact(func(tx fdb.Transaction) (any, error) {
					tx.Set(tuple.Tuple{[]byte(domain), 0, "lane", subscriber}, []byte("corrupt"))
					return nil, nil
				})
				must(err)
				must(foundationdb.Audit(ctx, c))
			}
			// open starts a process that requires the receipts and the mails that
			// it names. The returned functions store an event of each stream type.
			open := func(cell urdr.Cell, receipts, mails string) (app *urdr.App, createTask, archive func() error) {
				app = urdr.New(cell)
				event := urdr.Events(task.Created_builder{Title: "one"}.TaskEvent())
				work := func(stream *urdr.Stream[tasks.Task, *task.TaskEvent], name string) {
					if name != "" {
						urdr.On(urdr.NewAction(app, name, urdr.WithRequiredProcessing()), stream, (*task.TaskEvent).GetCreated, name,
							func(context.Context, urdr.ActionContext, *task.Created) error { return nil })
					}
				}
				tasksOf := task.NewTaskStream[tasks.Task](app)
				work(tasksOf, receipts)
				create := urdr.NewCommand(tasksOf, (*task.CreateTaskRequest).GetTaskId, func(tasks.Task, context.Context, *task.CreateTaskRequest) ([]*task.TaskEvent, error) {
					return event, nil
				})
				createTask = func() error {
					_, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID()}.Build())
					return err
				}
				if mails != "" {
					archived := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "archive")
					work(archived, mails)
					store := urdr.NewCommand(archived, (*task.RenameTaskRequest).GetTaskId, func(tasks.Task, context.Context, *task.RenameTaskRequest) ([]*task.TaskEvent, error) {
						return event, nil
					})
					archive = func() error {
						_, err := store.Execute(ctx, task.RenameTaskRequest_builder{TaskId: urdr.NewID()}.Build())
						return err
					}
				}
				return app, createTask, archive
			}

			old, oldTask, _ := open(cell, "", "")
			must(old.Migrate(ctx))
			must(oldTask())
			// The first process stops when it has placed its handlers. The mails are
			// for a stream type that the contract does not have yet.
			stopped, _, _ := open(stoppedCell{cell}, "receipts", "mails")
			want(connect.CodeCanceled, stopped.Migrate(ctx))
			damage("mails")
			first, newTask, archive := open(cell, "receipts", "mails")
			must(first.Migrate(ctx))
			must(newTask())
			want(connect.CodeUnavailable, archive())
			damage("receipts")
			for range 2 { // A process that has read the contract, and a new one.
				must(newTask())
				want(connect.CodeUnavailable, archive())
				want(connect.CodeFailedPrecondition, ops.CheckEmission(ctx, first))
				_, err = ops.BeginEmissionChange(ctx, first, "receipts")
				want(connect.CodeDataLoss, err)
				must(oldTask())
				first, newTask, archive = open(cell, "receipts", "mails")
				must(first.Migrate(ctx))
			}

			// A lane can also be damaged during the change. It stays closed until
			// someone ends it.
			other, otherTask, _ := open(cell, "other-receipts", "")
			change, err := ops.BeginEmissionChange(ctx, other, "other")
			must(err)
			damage("other-receipts")
			want(connect.CodeDataLoss, change.Complete(ctx))
			want(connect.CodeUnavailable, otherTask())
			must(ops.AbortEmissionChange(ctx, old, "other"))
			must(errors.Join(oldTask(), otherTask()))
		})
	}
}

// One damaged lane must neither stop the App nor the other shards, also after a
// restart and over HTTP.
func TestAppRunsBesideAHaltedLane(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			domain := rand.Text()
			c, err := foundationdb.OpenDomain(file, domain, domain, 2)
			if err != nil {
				t.Fatal(err)
			}
			db, err := fdb.OpenDatabase(file)
			if err != nil {
				t.Fatal(err)
			}
			cell := urdr.Cell(c)
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(c))
				defer srv.Close()
				if cell, err = urdr.Connect(ctx, srv.URL, srv.Client()); err != nil {
					t.Fatal(err)
				}
			}
			reader := sdkmetric.NewManualReader()
			open := func() (app *urdr.App, list, other *urdr.View, create *urdr.Command[tasks.Task, *task.CreateTaskRequest]) {
				reader = sdkmetric.NewManualReader()
				app = urdr.New(cell, urdr.WithExtensions(func(x *urdr.Extender) {
					x.MeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
				}))
				s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
				list, other = urdr.NewView(app, "list"), urdr.NewView(app, "other")
				for _, view := range []*urdr.View{list, other} {
					urdr.Observe(view, s, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
				}
				return app, list, other, task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
			}
			first, _, _, create := open()
			if err := first.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			var written [2]string
			for written[0] == "" || written[1] == "" {
				out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build())
				if err != nil {
					t.Fatal(err)
				}
				j, err := cell.ShardOf(tokens.End(t, out.Token))
				if err != nil {
					t.Fatal(err)
				}
				written[j] = out.Token
			}
			lane := tuple.Tuple{[]byte(domain), 0, "lane", "list"}
			if _, err := db.Transact(func(tx fdb.Transaction) (any, error) {
				tx.Set(lane, []byte("corrupt"))
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := foundationdb.Audit(ctx, c); err != nil {
				t.Fatal(err)
			}
			app, list, other, _ := open()
			if err := app.Migrate(ctx); err != nil {
				t.Fatal("a halted lane keeps the App from starting:", err)
			}
			stop := run(ctx, app)
			defer stop()
			for _, token := range written {
				if err := other.Await(ctx, token); err != nil {
					t.Error("the other View:", err)
				}
			}
			if err := list.Await(ctx, written[1]); err != nil {
				t.Error("the healthy shard:", err)
			}
			if err := list.Await(ctx, written[0]); connect.CodeOf(err) != connect.CodeDataLoss {
				t.Errorf("the halted shard = %v, want DataLoss", err)
			}
			// The metric tells the same as the status, also where nothing fails in
			// this process.
			stopped := func(when string, want map[string]int64) {
				t.Helper()
				st, err := ops.ReadStatus(ctx, app)
				if err != nil {
					t.Fatal(err)
				}
				for _, p := range st.Groups {
					if p.Stopped != (want[p.Name] == 1) {
						t.Errorf("%s: status = %+v", when, p)
					}
				}
				if got := gauges.ByReactor(t, reader, "urdr.stopped"); !maps.Equal(got, want) {
					t.Errorf("%s: urdr.stopped = %v, want %v", when, got, want)
				}
			}
			stopped("halted", map[string]int64{"list": 1, "other": 0})
			stop()

			if _, err := db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(lane); return nil, nil }); err != nil {
				t.Fatal(err)
			}
			app, list, _, _ = open()
			defer run(ctx, app)()
			for _, token := range written {
				if err := list.Await(ctx, token); err != nil {
					t.Error("after the recovery:", err)
				}
			}
			stopped("recovered", map[string]int64{"list": 0, "other": 0})
		})
	}
}

// run runs an App until stop returns.
func run(ctx context.Context, app *urdr.App, opts ...urdr.RunOption) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx, opts...) }()
	return sync.OnceFunc(func() { cancel(); <-done })
}

// A running View loses one lane. Its worker goes on with the other shard, and
// only the next registration brings the cleared one back.
func TestRunningViewGoesOnBesideAClearedLane(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			domain := rand.Text()
			c, err := foundationdb.OpenDomain(file, domain, domain, 2)
			if err != nil {
				t.Fatal(err)
			}
			db, err := fdb.OpenDatabase(file)
			if err != nil {
				t.Fatal(err)
			}
			cell := urdr.Cell(c)
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(c))
				defer srv.Close()
				if cell, err = urdr.Connect(ctx, srv.URL, srv.Client()); err != nil {
					t.Fatal(err)
				}
			}
			reader := sdkmetric.NewManualReader()
			var mu sync.Mutex
			got := map[string]int{}
			app := urdr.New(cell, urdr.WithExtensions(func(x *urdr.Extender) {
				x.MeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
			}))
			s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			list := urdr.NewView(app, "list", urdr.WithWorkers(1))
			urdr.Observe(list, s, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
				mu.Lock()
				defer mu.Unlock()
				got[d.Position]++
				return nil
			})
			create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
			// write appends to the shard j, and to no other one.
			write := func(j int) string {
				t.Helper()
				for {
					id := urdr.NewID()
					if store.Shard(store.StreamRef{Type: "task", ID: id}, 2) != j {
						continue
					}
					out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "one"}.Build())
					if err != nil {
						t.Fatal(err)
					}
					return out.Token
				}
			}
			stopped := func(when string, want bool) {
				t.Helper()
				st, err := ops.ReadStatus(ctx, app)
				if err != nil || st.Groups[0].Stopped != want || (gauges.ByReactor(t, reader, "urdr.stopped")["list"] == 1) != want {
					t.Errorf("%s: status = %+v, %v, want stopped %t", when, st, err, want)
				}
			}
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			defer run(ctx, app)()
			var passed []string
			for j := range 2 {
				token := write(j)
				if err := list.Await(ctx, token); err != nil {
					t.Fatal(err)
				}
				passed = append(passed, token)
			}
			stopped("before", false)
			if _, err := db.Transact(func(tx fdb.Transaction) (any, error) {
				tx.Clear(tuple.Tuple{[]byte(domain), 0, "lane", "list"})
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			waiting := write(0)
			for range 5 {
				token := write(1)
				if err := list.Await(ctx, token); err != nil {
					t.Fatal("the healthy shard:", err)
				}
				passed = append(passed, token)
				stopped("with a cleared lane", true)
			}
			mu.Lock()
			for _, token := range passed {
				if n := got[tokens.End(t, token)]; n != 1 {
					t.Errorf("%s came %d times, want once", token, n)
				}
			}
			if n := got[tokens.End(t, waiting)]; n != 0 || len(got) != len(passed) {
				t.Errorf("the cleared shard was delivered %d times, %d events in total", n, len(got))
			}
			mu.Unlock()

			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := list.Await(ctx, waiting); err != nil {
				t.Fatal("after the registration:", err)
			}
			stopped("after the registration", false)
		})
	}
}

// A View parks a stream and then loses its lane. After the documented recovery,
// one more failure must not pass for a success, whether it comes at once or
// with a later event.
func TestClearedLaneRetriesFailures(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, over := range []string{"direct", "http"} {
		for _, later := range []bool{false, true} {
			t.Run(over+" later="+strconv.FormatBool(later), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				domain := rand.Text()
				c, err := foundationdb.OpenDomain(file, domain, domain, 1)
				if err != nil {
					t.Fatal(err)
				}
				db, err := fdb.OpenDatabase(file)
				if err != nil {
					t.Fatal(err)
				}
				cell := urdr.Cell(c)
				if over == "http" {
					srv := httptest.NewServer(cluster.Handler(c))
					defer srv.Close()
					if cell, err = urdr.Connect(ctx, srv.URL, srv.Client()); err != nil {
						t.Fatal(err)
					}
				}
				var failures, failed atomic.Int64 // Still to come, and seen.
				applied := map[string]*atomic.Int64{"created": {}, "completed": {}}
				retried := make(chan struct{}, 1)
				open := func() (*urdr.App, *urdr.View, *urdr.Stream[tasks.Task, *task.TaskEvent]) {
					app := urdr.New(cell)
					s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
					list := urdr.NewView(app, "list", urdr.WithMaxBackoff(10*time.Millisecond))
					urdr.Observe(list, s, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
						if failures.Add(-1) >= 0 {
							if failed.Add(1) == 2 {
								retried <- struct{}{}
							}
							return errors.New("destination down")
						}
						kind := "created"
						if d.Event.GetCompleted() != nil {
							kind = "completed"
						}
						applied[kind].Add(1)
						return nil
					})
					return app, list, s
				}
				lane := func(raw []byte) {
					t.Helper()
					if _, err := db.Transact(func(tx fdb.Transaction) (any, error) {
						key := tuple.Tuple{[]byte(domain), 0, "lane", "list"}
						if raw == nil {
							tx.Clear(key)
						} else {
							tx.Set(key, raw)
						}
						return nil, nil
					}); err != nil {
						t.Fatal(err)
					}
				}

				first, _, s := open()
				if err := first.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				create, complete := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create), task.NewTaskServiceCompleteTaskCommand(s, tasks.Task.Complete)
				created, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "1", Title: "one"}.Build())
				if err != nil {
					t.Fatal(err)
				}
				failures.Store(1 << 40)
				stop := run(ctx, first)
				select {
				case <-retried: // The second failure follows an Ack that parked the stream.
				case <-ctx.Done():
				}
				stop()
				lane([]byte("corrupt"))
				if err := foundationdb.Audit(ctx, c); err != nil {
					t.Fatal(err)
				}
				lane(nil)

				second, list, _ := open()
				failures.Store(1)
				if later {
					failures.Store(0)
				}
				if err := second.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				urdrtest.Run(t, second)
				await := func(kind, token string) {
					t.Helper()
					if err := list.Await(ctx, token); err != nil {
						t.Fatal(kind, err)
					}
					if n := applied[kind].Load(); n != 1 {
						t.Errorf("Await returned after %d applications of the %s event", n, kind)
					}
				}
				await("created", created.Token)
				if later {
					failures.Store(1)
				}
				completed, err := complete.Execute(ctx, task.CompleteTaskRequest_builder{TaskId: "1"}.Build())
				if err != nil {
					t.Fatal(err)
				}
				await("completed", completed.Token)
				urdrtest.Settle(t, second)
				if n := failures.Load(); n >= 0 {
					t.Error("the handler did not fail after the recovery")
				}
				st, err := ops.ReadStatus(ctx, second)
				if err != nil || st.Groups[0].Parked != 0 || st.Groups[0].Behind != 0 || st.Groups[0].Stopped {
					t.Errorf("status = %+v, %v", st, err)
				}
			})
		}
	}
}

// An operator clears the lanes of a group without stopping its worker, against
// the runbook. Events from before the group must still not reach it.
func TestRunningReactorWaitsAfterItsLanesAreCleared(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			domain := rand.Text()
			c, err := foundationdb.OpenDomain(file, domain, domain, 1)
			if err != nil {
				t.Fatal(err)
			}
			db, err := fdb.OpenDatabase(file)
			if err != nil {
				t.Fatal(err)
			}
			cell := urdr.Cell(c)
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(c))
				defer srv.Close()
				if cell, err = urdr.Connect(ctx, srv.URL, srv.Client()); err != nil {
					t.Fatal(err)
				}
			}
			reader := sdkmetric.NewManualReader()
			got := make(chan string, 16)
			release := func(opts ...urdr.Option) (*urdr.App, *urdr.View, func() string) {
				app := urdr.New(cell, opts...)
				s := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
				mail := urdr.NewView(app, "mail", urdr.WithStart(urdr.FromNow()))
				urdr.Observe(mail, s, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
					got <- d.Position
					return nil
				})
				create := task.NewTaskServiceCreateTaskCommand(s, tasks.Task.Create)
				return app, mail, func() string {
					t.Helper()
					out, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: urdr.NewID(), Title: "one"}.Build())
					if err != nil {
						t.Fatal(err)
					}
					return out.Token
				}
			}
			app, mail, write := release(urdr.WithExtensions(func(x *urdr.Extender) {
				x.MeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
			}))
			write() // Before the group starts.
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			defer run(ctx, app)()
			first := write()
			if err := mail.Await(ctx, first); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Transact(func(tx fdb.Transaction) (any, error) {
				tx.Clear(tuple.Tuple{[]byte(domain), 0, "lane", "mail"})
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			write()
			st, err := ops.ReadStatus(ctx, app)
			if err != nil || !st.Groups[0].Stopped || gauges.ByReactor(t, reader, "urdr.stopped")["mail"] != 1 {
				t.Errorf("status without a lane = %+v, %v", st, err)
			}
			// Ask as the worker does, so that it had its chance.
			contracts, err := cellstate.Contracts(ctx, cell, []string{"mail"})
			if err != nil {
				t.Fatal(err)
			}
			for range 3 {
				d, err := cell.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "mail", ContractId: cellstate.ContractID(contracts[0])}.Build())
				if err != nil || !d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
					t.Fatalf("a pull = %v, %v", d, err)
				}
			}
			next, _, _ := release()
			if err := next.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			last := write()
			if err := mail.Await(ctx, last); err != nil {
				t.Fatal(err)
			}
			if a, b := <-got, <-got; len(got) != 0 || a != tokens.End(t, first) || b != tokens.End(t, last) {
				t.Errorf("the group got %s, %s and %d more", a, b, len(got))
			}
			if st, err := ops.ReadStatus(ctx, app); err != nil || st.Groups[0].Stopped {
				t.Errorf("status after the start = %+v, %v", st, err)
			}
		})
	}
}

func TestTasks(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "owner"), 10*time.Second)
	defer cancel()
	open := func() urdr.Cell {
		client, err := foundationdb.OpenDomain("/tmp/4500.cluster", "tasks", "tasks-a", 2)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	peer := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(open()), "task")

	id := urdr.NewID()
	create := task.NewTaskServiceCreateTaskCommand(peer, tasks.Task.Create)
	first, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: id, Title: "first", CommandId: urdr.NewID()}.Build())
	if err != nil || first.Version != 1 {
		t.Fatal(first, err)
	}
	probe := &interrupted{Cell: open(), before: func() {
		other := task.NewTaskServiceRenameTaskCommand(peer, tasks.Task.Rename)
		result, e := other.Execute(ctx, task.RenameTaskRequest_builder{TaskId: id, Title: "second", CommandId: urdr.NewID()}.Build())
		if e != nil || result.Version != 2 {
			t.Fatal(result, e)
		}
	}}
	app := urdr.New(probe)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	rename := task.NewTaskServiceRenameTaskCommand(stream, tasks.Task.Rename)
	req := task.RenameTaskRequest_builder{TaskId: id, Title: "third", CommandId: urdr.NewID()}.Build()
	result, err := rename.Execute(ctx, req)
	if err != nil || probe.attempts != 2 || result.Version != 3 || result.Token == "" {
		t.Fatal(result, probe.attempts, err)
	}
	coldApp := urdr.New(open())
	cold := urdr.NewStream[tasks.Task, *task.TaskEvent](coldApp, "task")
	state, version, err := cold.State(ctx, id)
	if err != nil || version != 3 || state.Title != "third" {
		t.Fatal(state, version, err)
	}
	replay, err := task.NewTaskServiceRenameTaskCommand(cold, tasks.Task.Rename).Execute(ctx, req)
	if err != nil || replay.Token != result.Token {
		t.Fatal(replay, err)
	}
	r := urdr.NewView(coldApp, "titles")
	positions := make(chan string, 3)
	urdr.Observe(r, cold, func(ctx context.Context, d urdr.Delivery[*task.TaskEvent]) error {
		select {
		case positions <- d.Position:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	renames := urdr.NewView(coldApp, "renames")
	renamed := make(chan string, 2)
	urdr.ObserveTo(renames, cold, (*task.TaskEvent).GetRenamed, func(ctx context.Context, _ urdr.Delivery[*task.TaskEvent], ev *task.Renamed) error {
		select {
		case renamed <- ev.GetTitle():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	urdrtest.RunContext(ctx, t, coldApp)
	if err := r.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, coldApp)
	st, err := ops.ReadStatus(ctx, coldApp)
	if err != nil || len(st.Groups) != 2 || st.Groups[0].Behind != 0 || st.Groups[1].Behind != 0 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	if err := foundationdb.Audit(ctx, probe.Cell); err != nil {
		t.Fatalf("foundationdb.Audit = %v", err)
	}
	if len(positions) != 3 || <-positions != tokens.End(t, first.Token) || <-positions == "" || <-positions != tokens.End(t, result.Token) {
		t.Fatal("delivery positions")
	}
	if len(renamed) != 2 || <-renamed != "second" || <-renamed != "third" {
		t.Fatal("ObserveTo renames")
	}
}

func TestDomain(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, n := range []int{1, 2, 3, 256} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			domain := "typed" + strconv.Itoa(n)
			open := func() *urdr.App {
				c, e := foundationdb.OpenDomain(file, domain, domain, n)
				if e != nil {
					t.Fatal(e)
				}
				return urdr.New(c)
			}
			app := open()
			if _, e := foundationdb.OpenDomain(file, domain, domain, 257-n); e == nil {
				t.Fatal("changed shards")
			}

			ctx, cancel := context.WithTimeout(urdr.WithActor(t.Context(), "owner"), 20*time.Second)
			defer cancel()
			id, key := urdr.NewID(), urdr.NewID()
			a := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
			b := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			create := task.NewTaskServiceCreateTaskCommand(a, tasks.Task.Create)
			add := load.NewLoadServiceAddItemCommand(b, loadcart.State.Add)
			req := task.CreateTaskRequest_builder{TaskId: id, CommandId: key, Title: "pack"}.Build()
			item := load.AddItemRequest_builder{CartId: id, CommandId: key, Sku: "tea", Quantity: 2}.Build()
			x, e := create.Execute(ctx, req)
			if e != nil || x.Version != 1 {
				t.Fatal(x, e)
			}
			y, e := add.Execute(ctx, item)
			if e != nil || y.Version != 1 || x.Token == y.Token {
				t.Fatal(y, e)
			}
			cold := open()
			if e := cold.Check(ctx); e != nil {
				t.Fatal(e)
			}
			ta := urdr.NewStream[tasks.Task, *task.TaskEvent](cold, "task")
			ca := urdr.NewStream[loadcart.State, *load.CartEvent](cold, "cart")
			xx, e := task.NewTaskServiceCreateTaskCommand(ta, tasks.Task.Create).Execute(ctx, req)
			if e != nil || xx.Token != x.Token || xx.State.Title != "pack" {
				t.Fatal(xx, e)
			}
			yy, e := load.NewLoadServiceAddItemCommand(ca, loadcart.State.Add).Execute(ctx, item)
			if e != nil || yy.Token != y.Token || yy.State.Lines["tea"] != 2 {
				t.Fatal(yy, e)
			}
			r := urdr.NewView(cold, "both")
			tasksSeen, cartsSeen := make(chan string, 2), make(chan string, 2)
			urdr.Observe(r, ta, func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error { tasksSeen <- d.Position; return nil })
			urdr.Observe(r, ca, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error { cartsSeen <- d.Position; return nil })
			done := make(chan struct{})
			go func() { defer close(done); cold.Run(ctx) }()
			defer func() { cancel(); <-done }()
			for _, token := range []string{x.Token, y.Token} {
				if e := r.Await(ctx, token); e != nil {
					t.Fatal(e)
				}
			}
			if len(tasksSeen) != 1 || len(cartsSeen) != 1 || <-tasksSeen != tokens.End(t, x.Token) || <-cartsSeen != tokens.End(t, y.Token) {
				t.Fatal("wrong deliveries")
			}
		})
	}
}

type fdbMemPublisher struct {
	mu   sync.Mutex
	msgs []publish.Message
}

func (p *fdbMemPublisher) Publish(_ context.Context, msgs []publish.Message) error {
	p.mu.Lock()
	p.msgs = append(p.msgs, msgs...)
	p.mu.Unlock()
	return nil
}

func TestRelayAndSaga(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx, cancel := context.WithTimeout(urdr.WithCorrelationID(urdr.WithActor(t.Context(), "owner"), "fdb-corr"), 15*time.Second)
	defer cancel()

	client, err := foundationdb.OpenDomain("/tmp/4501.cluster", "relay-saga", "relay-saga", 4)
	if err != nil {
		t.Fatal(err)
	}
	app := urdr.New(client)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	create := task.NewTaskServiceCreateTaskCommand(stream, tasks.Task.Create)
	rename := task.NewTaskServiceRenameTaskCommand(stream, tasks.Task.Rename)

	// Pre-create "mirror-taken" so Send receives AlreadyExists and triggers compensation.
	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "mirror-taken", Title: "existing"}.Build()); err != nil {
		t.Fatal(err)
	}

	saga := urdr.NewAction(app, "saga")
	urdr.On(saga, stream, (*task.TaskEvent).GetCreated, "mirror", func(ctx context.Context, d urdr.ActionContext, ev *task.Created) error {
		if d.ID != "src-ok" && d.ID != "src-taken" {
			return nil
		}
		targetID := "mirror-ok"
		if d.ID == "src-taken" {
			targetID = "mirror-taken"
		}
		if key := d.Effect("mirror"); key == "" || key != d.Effect("mirror") {
			t.Errorf("non-deterministic Effect")
		}
		_, rej, err := create.Send(ctx, d, "mirror", task.CreateTaskRequest_builder{
			TaskId: targetID, Title: "copy:" + ev.GetTitle(),
		}.Build())
		if err != nil {
			return err
		}
		if rej != nil {
			_, compRej, compErr := rename.Send(ctx, d, "compensate", task.RenameTaskRequest_builder{
				TaskId: d.ID, Title: "compensated",
			}.Build())
			if compErr != nil {
				return compErr
			}
			if compRej != nil {
				return compRej
			}
			return nil
		}
		return nil
	})

	pub := &fdbMemPublisher{}
	relay := urdr.NewRelay(app, "outbox", pub)
	urdr.Publish(relay, stream)

	urdrtest.RunContext(ctx, t, app)

	okRes, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "src-ok", Title: "hello"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.Execute(ctx, task.CreateTaskRequest_builder{TaskId: "src-taken", Title: "dup"}.Build()); err != nil {
		t.Fatal(err)
	}

	urdrtest.Settle(t, app)
	if err := relay.Await(ctx, okRes.Token); err != nil {
		t.Fatalf("relay.Await = %v", err)
	}

	mirrored, ver, err := stream.State(ctx, "mirror-ok")
	if err != nil || ver != 1 || mirrored.Title != "copy:hello" {
		t.Fatalf("mirrored = %+v ver=%d err=%v", mirrored, ver, err)
	}
	comp, cver, err := stream.State(ctx, "src-taken")
	if err != nil || cver != 2 || comp.Title != "compensated" {
		t.Fatalf("compensated = %+v ver=%d err=%v", comp, cver, err)
	}

	pub.mu.Lock()
	defer pub.mu.Unlock()
	found := false
	for _, m := range pub.msgs {
		if m.ID == tokens.End(t, okRes.Token) {
			var ev v.Event
			if err := proto.Unmarshal(m.Value, &ev); err != nil {
				t.Fatalf("unmarshal relay message = %v", err)
			}
			if ev.GetPosition() != tokens.End(t, okRes.Token) || ev.GetMetadata().GetCorrelationId() != "fdb-corr" {
				t.Fatalf("published FDB event = key=%q corr=%q", ev.GetPosition(), ev.GetMetadata().GetCorrelationId())
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("relay did not publish okRes token %q (got %d messages)", okRes.Token, len(pub.msgs))
	}
}

// pullGrant pulls for a subscriber without a handler version.
func pullGrant(ctx context.Context, c interface {
	PullDelivery(context.Context, *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error)
}, name string) (*v.PullResponse, error) {
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
	return d.GetGrant(), err
}
