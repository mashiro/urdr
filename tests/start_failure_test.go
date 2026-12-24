package urdr_test

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// startGate lets a test answer the registrations of some subscribers. While the
// Cell waits for an answer, Run has finished with every earlier one.
type startGate struct {
	urdr.Cell
	held  atomic.Pointer[map[string]bool]
	asked chan startAsked
}

type startAsked struct {
	name   string
	answer chan error
}

func (g *startGate) hold(names ...string) {
	held := map[string]bool{}
	for _, name := range names {
		held[name] = true
	}
	g.held.Store(&held)
}

func (g *startGate) StartSubscriber(ctx context.Context, r *urdrv1.StartSubscriberRequest) (*urdrv1.StartSubscriberResponse, error) {
	if held := g.held.Load(); held != nil && (*held)[r.GetSubscriber()] {
		a := startAsked{r.GetSubscriber(), make(chan error)}
		select {
		case g.asked <- a:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case err := <-a.answer:
			if err != nil {
				return nil, err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.Cell.StartSubscriber(ctx, r)
}

// next waits until Run registers the subscriber, and returns what answers it.
func (g *startGate) next(t *testing.T, name string) (answer func(error)) {
	t.Helper()
	select {
	case a := <-g.asked:
		if a.name != name {
			t.Fatalf("Run registers %s, want %s", a.name, name)
		}
		return func(err error) { a.answer <- err }
	case <-awaitCtx(t).Done():
		t.Fatalf("Run does not register %s", name)
		return nil
	}
}

var (
	errStartRefused = connect.NewError(connect.CodeInvalidArgument, "start refused")
	errStartAway    = connect.NewError(connect.CodeUnavailable, "start away")
	errHandler      = errors.New("handler broken")
)

// wantErrs checks how often Err shows each failure.
func wantErrs(t *testing.T, when string, r *urdr.Reactor, want map[error]int) {
	t.Helper()
	shown := ""
	if err := r.Err(); err != nil {
		shown = err.Error()
	}
	for _, err := range []error{errStartRefused, errStartAway, errHandler} {
		if got := strings.Count(shown, err.Error()); got != want[err] {
			t.Errorf("%s, Err shows %q %d times, want %d: %q", when, err, got, want[err], shown)
		}
	}
}

func newStartGate(t *testing.T) (*startGate, *fixture) {
	t.Helper()
	_, open := testStore(t)
	g := &startGate{Cell: open(), asked: make(chan startAsked)}
	f := newFixtureFor(nil, func() urdr.Cell { return g })
	if err := f.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return g, f
}

// A refusal stays until the Cell answers otherwise. A failure of a start stays
// while Run tries again. Neither hides or repeats another one.
func TestErrShowsEachReasonOnce(t *testing.T) {
	t.Parallel()
	g, f := newStartGate(t)
	var repaired atomic.Bool
	failed := make(chan struct{}, 1)
	bad, late := urdr.NewReactor(f.app, "bad"), urdr.NewReactor(f.app, "late")
	urdr.Observe(bad, f.accounts, func(context.Context, accountDelivery) error {
		if repaired.Load() {
			return nil
		}
		select {
		case failed <- struct{}{}:
		default:
		}
		return errHandler
	})
	urdr.Observe(late, f.accounts, func(context.Context, accountDelivery) error { return nil })
	out, err := f.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}

	// The failure of the handler outlives the Run in which it happened.
	stop := run(t, f.app)
	<-failed
	wantFailure(t, bad)
	stop()
	wantErrs(t, "after a failed handler", bad, map[error]int{errHandler: 1})

	g.hold("bad", "late")
	stop = run(t, f.app)
	g.next(t, "bad")(errStartRefused)
	for round := range 3 {
		answer := g.next(t, "late")
		wantErrs(t, "while another one starts", bad, map[error]int{errHandler: 1, errStartRefused: 1})
		wantErrs(t, "while it starts", late, map[error]int{errStartAway: min(round, 1)})
		answer(errStartAway)
	}
	stop()
	wantErrs(t, "after Run", bad, map[error]int{errHandler: 1, errStartRefused: 1})
	wantErrs(t, "after Run", late, nil)

	// The next Run gets no answer from the Cell, so the refusal is the last one.
	stop = run(t, f.app)
	for round := range 2 {
		answer := g.next(t, "bad")
		wantErrs(t, "while Run asks again", bad, map[error]int{errHandler: 1, errStartRefused: 1, errStartAway: round})
		answer(errStartAway)
	}
	stop()
	wantErrs(t, "after no answer", bad, map[error]int{errHandler: 1, errStartRefused: 1})

	// The refusal also replaces the failure of the round before.
	stop = run(t, f.app)
	g.next(t, "bad")(errStartAway)
	g.next(t, "bad")(errStartRefused)
	answer := g.next(t, "late")
	wantErrs(t, "after a second refusal", bad, map[error]int{errHandler: 1, errStartRefused: 1})
	answer(nil)
	stop()

	repaired.Store(true)
	run(t, f.app)
	g.next(t, "bad")(nil)
	answer = g.next(t, "late")
	wantErrs(t, "once accepted", bad, map[error]int{errHandler: 1})
	answer(nil)
	if err := bad.Await(awaitCtx(t), out.Token); err != nil {
		t.Fatal(err)
	}
	wantErrs(t, "once repaired", bad, nil)
	wantErrs(t, "once started", late, nil)
}

// One failure ends a round, so the round says nothing about the others.
func TestErrKeepsAFailureThatWasNotTriedAgain(t *testing.T) {
	t.Parallel()
	g, f := newStartGate(t)
	// Each round registers a handler version again.
	first := urdr.NewReactor(f.app, "first", urdr.WithHandlerVersion(1))
	second := urdr.NewReactor(f.app, "second", urdr.WithHandlerVersion(1))
	for _, r := range []*urdr.Reactor{first, second} {
		urdr.Observe(r, f.accounts, func(context.Context, accountDelivery) error { return nil })
	}
	away := map[error]int{errStartAway: 1}
	g.hold("first", "second")
	run(t, f.app)
	g.next(t, "first")(nil)
	g.next(t, "second")(errStartAway)

	answer := g.next(t, "first")
	wantErrs(t, "in the second round", first, nil)
	wantErrs(t, "in the second round", second, away)
	answer(errStartAway)

	answer = g.next(t, "first")
	wantErrs(t, "in the third round", first, away)
	wantErrs(t, "in the third round", second, away)
	answer(nil)

	answer = g.next(t, "second")
	wantErrs(t, "once it was accepted", first, nil)
	wantErrs(t, "before it was accepted", second, away)
	answer(nil)
	out, err := f.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Await(awaitCtx(t), out.Token); err != nil {
		t.Fatal(err)
	}
	wantErrs(t, "once started", second, nil)
}

// Migrate reports the failure that ends the round. Run also reports the
// earlier wait for a missing copy source on the reactor that needs it.
func TestErrKeepsTheWaitForASource(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []urdr.ReactorOption
	}{
		{"during copy", []urdr.ReactorOption{urdr.WithStart(urdr.FromReactor("another"))}},
		{"after copy", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			g, f := newStartGate(t)
			depositTo(t, f, "1", 5)
			moved := urdr.NewReactor(f.app, "moved", urdr.WithStart(urdr.FromReactor("elsewhere")))
			other := urdr.NewReactor(f.app, "other", tc.opts...)
			for _, r := range []*urdr.Reactor{moved, other} {
				urdr.Observe(r, f.accounts, func(context.Context, accountDelivery) error { return nil })
			}
			g.hold("moved", "other")
			ctx := awaitCtx(t)
			migrated := make(chan error, 1)
			go func() { migrated <- f.app.Migrate(ctx) }()
			g.next(t, "moved")(nil)
			g.next(t, "other")(errStartAway)
			if err := <-migrated; !errors.Is(err, errStartAway) {
				t.Errorf("Migrate() = %v, want %v", err, errStartAway)
			}

			stop := run(t, f.app)
			g.next(t, "moved")(nil)
			g.next(t, "other")(errStartAway)
			g.next(t, "moved") // The second round has begun.
			wantErrs(t, "during retry", other, map[error]int{errStartAway: 1})
			if err := moved.Err(); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "elsewhere") {
				t.Errorf("moved.Err() = %v, want the wait for elsewhere", err)
			}
			stop()
			if err := moved.Err(); err != nil {
				t.Errorf("after stopping, moved.Err() = %v", err)
			}
		})
	}
}

// A reactor gets its position before it gets its version. A failure of the
// first step is over once that step is done, also if another reactor then ends
// the round.
func TestErrForgetsAFailureOnceThePositionIsCopied(t *testing.T) {
	t.Parallel()
	g, f := newStartGate(t)
	other, source := urdr.NewReactor(f.app, "other"), urdr.NewReactor(f.app, "source")
	moved := urdr.NewReactor(f.app, "moved", urdr.WithHandlerVersion(1), urdr.WithStart(urdr.FromReactor("source")))
	for _, r := range []*urdr.Reactor{other, source, moved} {
		urdr.Observe(r, f.accounts, func(context.Context, accountDelivery) error { return nil })
	}
	g.hold("other", "moved")
	run(t, f.app)
	g.next(t, "moved")(errStartAway)
	answer := g.next(t, "moved")
	wantErrs(t, "before the position is copied", moved, map[error]int{errStartAway: 1})
	answer(nil)
	answer = g.next(t, "other")
	wantErrs(t, "once the position is copied", moved, nil)
	answer(nil)
	g.next(t, "moved")(nil)
	out, err := f.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	if err := moved.Await(awaitCtx(t), out.Token); err != nil {
		t.Fatal(err)
	}
}

type logHook struct{ handle func(slog.Record) }

func (h logHook) Enabled(context.Context, slog.Level) bool { return true }
func (h logHook) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h logHook) WithGroup(string) slog.Handler            { return h }
func (h logHook) Handle(_ context.Context, r slog.Record) error {
	h.handle(r)
	return nil
}

// Whoever looks as soon as the refusal is logged finds it, and finds it once.
// It replaces the log of the process, so it does not run beside other tests.
func TestErrShowsARefusalOnceWhenItIsLogged(t *testing.T) {
	g, f := newStartGate(t)
	bad := urdr.NewReactor(f.app, "bad")
	urdr.Observe(bad, f.accounts, func(context.Context, accountDelivery) error { return nil })
	logged := make(chan struct{}, 1)
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		// SetDefault also redirected the log package, which previous writes to.
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	slog.SetDefault(slog.New(logHook{func(r slog.Record) {
		if strings.Contains(r.Message, "not running a reactor") {
			wantErrs(t, "when the refusal is logged", bad, map[error]int{errStartRefused: 1})
			select {
			case logged <- struct{}{}:
			default:
			}
		}
	}}))
	g.hold("bad")
	for range 2 {
		stop := run(t, f.app)
		g.next(t, "bad")(errStartRefused)
		select {
		case <-logged:
		case <-awaitCtx(t).Done():
			t.Fatal("the refusal is not logged")
		}
		stop()
	}
}
