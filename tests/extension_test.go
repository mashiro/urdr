package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
)

// journal records what extensions do, in order.
type journal struct {
	mu      sync.Mutex
	entries []string
}

func (j *journal) add(entry string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.entries = append(j.entries, entry)
}

func (j *journal) interceptor(name string) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			j.add(name)
			return next(ctx, spec, stream)
		}
	}
}

func (j *journal) list() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.entries)
}

// recording is an extension writing to j when it starts and stops, and
// failing to start with fail.
func recording(j *journal, name string, fail error) urdr.Extension {
	return func(x *urdr.Extender) {
		x.OnStart(func(context.Context) (func(context.Context) error, error) {
			if fail != nil {
				return nil, fail
			}
			j.add("start " + name)
			return func(context.Context) error {
				j.add("stop " + name)
				return nil
			}, nil
		})
	}
}

func TestExtensionsStartInOrderAndStopInReverse(t *testing.T) {
	accountApps(t, testExtensionsStartInOrderAndStopInReverse)
}

func testExtensionsStartInOrderAndStopInReverse(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(recording(j, "a", nil), recording(j, "b", nil)))
	stop, err := f.app.StartExtensions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"start a", "start b", "stop b", "stop a"}; !slices.Equal(j.list(), want) {
		t.Errorf("journal = %v, want %v", j.list(), want)
	}
}

func TestAnExtensionFailingToStartStopsThoseStarted(t *testing.T) {
	accountApps(t, testAnExtensionFailingToStartStopsThoseStarted)
}

func testAnExtensionFailingToStartStopsThoseStarted(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	j := &journal{}
	failed := errors.New("no collector")
	f := newFixture(t, urdr.WithExtensions(recording(j, "a", nil), recording(j, "b", failed)))
	if _, err := f.app.StartExtensions(t.Context()); !errors.Is(err, failed) {
		t.Errorf("StartExtensions = %v, want %v", err, failed)
	}
	if want := []string{"start a", "stop a"}; !slices.Equal(j.list(), want) {
		t.Errorf("journal = %v, want %v", j.list(), want)
	}
}

func TestExtensionsInterceptorsWrapTheApplications(t *testing.T) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(
		func(x *urdr.Extender) { x.Interceptors(j.interceptor("a")) },
		func(x *urdr.Extender) { x.Interceptors(j.interceptor("b")) },
	))
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts), urdr.Interceptors(j.interceptor("application"))))
	t.Cleanup(srv.Close)
	subscribePastTheEnd(awaitCtx(t), t, srv)
	if want := []string{"a", "b", "application"}; !slices.Equal(j.list(), want) {
		t.Errorf("interceptors ran as %v, want %v", j.list(), want)
	}
}

func TestUsingAnExtenderAfterItsExtensionPanics(t *testing.T) {
	accountApps(t, testUsingAnExtenderAfterItsExtensionPanics)
}

func testUsingAnExtenderAfterItsExtensionPanics(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	var kept *urdr.Extender
	newFixture(t, urdr.WithExtensions(func(x *urdr.Extender) { kept = x }))
	defer func() {
		if recover() == nil {
			t.Error("an Extender used after its Extension did not panic")
		}
	}()
	kept.Interceptors()
}
