package urdr_test

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/urdrtest"
)

// closer records when it is closed and returns err.
type closer struct {
	name   string
	err    error
	closed *[]string
	mu     *sync.Mutex
}

func (c closer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	*c.closed = append(*c.closed, c.name)
	return c.err
}

// observed returns a connected App with one reactor, which counts the
// handlers running.
func observed(t *testing.T, opts ...urdr.Option) (*urdr.App, *urdr.Reactor) {
	t.Helper()
	app := urdr.ConnectClient(urdrtest.NewCluster("task"), opts...)
	stream := urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
	r := urdr.NewReactor(app, "titles")
	urdr.Observe(r, stream, func(context.Context, urdr.Delivery[*task.TaskEvent]) error { return nil })
	return app, r
}

func TestCloseClosesOwnedResourcesOnce(t *testing.T) {
	var mu sync.Mutex
	var closed []string
	failed := errors.New("second failed")
	app := urdr.ConnectClient(urdrtest.NewCluster("task"),
		urdr.WithCloser(closer{"first", nil, &closed, &mu}),
		urdr.WithCloser(closer{"second", failed, &closed, &mu}))
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = app.Close() })
	}
	wg.Wait()
	errs = append(errs, app.Close())
	var first int
	for _, err := range errs {
		switch {
		case errors.Is(err, failed):
			first++
		case err != nil:
			t.Fatalf("Close = %v", err)
		}
	}
	if first != 1 {
		t.Fatalf("%d calls returned the closers' error, want only the first", first)
	}
	if !slices.Equal(closed, []string{"second", "first"}) {
		t.Fatalf("closed %v, want each closer once in reverse order", closed)
	}
}

func TestCloseNilApp(t *testing.T) {
	var app *urdr.App
	if err := app.Close(); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("Close on a nil App = %v, want fs.ErrInvalid", err)
	}
}

func TestWithCloserNilPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("WithCloser(nil) did not panic")
		}
	}()
	urdr.WithCloser(nil)
}

// Close stops every Run call, waits for them to return and only then closes
// what the App owns.
func TestCloseStopsRun(t *testing.T) {
	var running atomic.Int32
	var mu sync.Mutex
	var closed []string
	var whenClosed int32
	app, r := observed(t, urdr.WithCloser(closerFunc(func() error {
		mu.Lock()
		defer mu.Unlock()
		closed = append(closed, "store")
		whenClosed = running.Load()
		return nil
	})))
	done := make(chan struct{}, 2)
	for _, opt := range []urdr.RunOption{urdr.Only(r), urdr.Except(r)} {
		running.Add(1)
		go func() {
			defer func() { running.Add(-1); done <- struct{}{} }()
			app.Run(context.Background(), opt)
		}()
	}
	time.Sleep(50 * time.Millisecond)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after Close")
		}
	}
	if len(closed) != 1 || whenClosed != 0 {
		t.Fatalf("closed %v with %d Run calls active, want once after all returned", closed, whenClosed)
	}
}

func TestRunAndServeAfterClose(t *testing.T) {
	app, _ := observed(t)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	ran := make(chan struct{})
	go func() {
		app.Run(context.Background())
		close(ran)
	}()
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("Run after Close did not return")
	}
	if err := app.Serve(context.Background(), "127.0.0.1:0"); !errors.Is(err, urdr.ErrClosed) {
		t.Fatalf("Serve after Close = %v, want ErrClosed", err)
	}
}

func TestCloseStopsServe(t *testing.T) {
	app, _ := observed(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	served := make(chan error, 1)
	go func() { served <- app.Serve(context.Background(), addr) }()
	ready := false
	for range 100 {
		if res, err := http.Get("http://" + addr + "/readyz"); err == nil {
			_ = res.Body.Close()
			ready = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ready {
		t.Fatal("Serve did not start")
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Serve stopped by Close = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after Close")
	}
}

// After Close the App no longer reports its reactors' progress.
func TestCloseStopsStatusMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	app, _ := observed(t, urdr.WithExtensions(func(x *urdr.Extender) { x.MeterProvider(mp) }))
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan struct{})
	go func() {
		app.Run(ctx)
		close(ran)
	}()
	defer func() { cancel(); <-ran }()
	lag := func() bool {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name == "urdr.lag.events" {
					return true
				}
			}
		}
		return false
	}
	deadline := time.Now().Add(5 * time.Second)
	for !lag() {
		if time.Now().After(deadline) {
			t.Fatal("no urdr.lag.events while running")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if lag() {
		t.Fatal("urdr.lag.events reported after Close")
	}
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }
