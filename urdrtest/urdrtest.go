// Package urdrtest tests an urdr application: its command handlers as
// given, when, then without a database, and its background work running
// against one.
//
//	urdrtest.Decide(t, Cart.RemoveItem, urdr.Events(added("apple", 2)), removeReq("apple")).
//		Then(removed("apple", 2))
//
// For a database to run against, see the postgres/pgtest package.
package urdrtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/google/go-cmp/cmp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/engine"
)

// Decision is what a handler decided.
type Decision[S any, E proto.Message] struct {
	t testing.TB
	// Events are the events it decided, and State the state after them.
	Events []E
	State  S
	// Err is its rejection as a client would get it, or nil.
	Err *connect.Error
}

// Decide runs a command handler on the state the given events build (each
// applied in order, as stored events are), and returns what it decided.
// The handler's errors become what a client would get: a *connect.Error
// keeps its code, and any other error is FailedPrecondition.
func Decide[S urdr.State[S, E], E, C proto.Message](t testing.TB, decide urdr.Decide[S, E, C], given []E, cmd C) Decision[S, E] {
	t.Helper()
	var state S
	for _, e := range given {
		state = state.Apply(e)
	}
	events, err := decide(state, t.Context(), cmd)
	if err != nil {
		return Decision[S, E]{t: t, State: state, Err: engine.Rejection(err)}
	}
	for _, e := range events {
		state = state.Apply(e)
	}
	return Decision[S, E]{t: t, Events: events, State: state}
}

// Then fails the test unless the handler accepted the command and decided
// exactly the events (compared as protobuf messages).
func (d Decision[S, E]) Then(want ...E) Decision[S, E] {
	d.t.Helper()
	if d.Err != nil {
		d.t.Fatalf("the command was rejected (%v), want it accepted", d.Err)
	}
	if diff := diffEvents(d.Events, want); diff != "" {
		d.t.Errorf("decided events differ (-got +want):\n%s", diff)
	}
	return d
}

// ThenRejected fails the test unless the handler rejected the command with
// the code.
func (d Decision[S, E]) ThenRejected(code connect.Code) Decision[S, E] {
	d.t.Helper()
	if d.Err == nil {
		d.t.Fatalf("the command was accepted with %d events, want it rejected with %v", len(d.Events), code)
	}
	if d.Err.Code() != code {
		d.t.Errorf("the command was rejected with %v (%v), want %v", d.Err.Code(), d.Err.Message(), code)
	}
	return d
}

func diffEvents[E proto.Message](got, want []E) string {
	return cmp.Diff(got, want, protocmp.Transform())
}

// Decision2 is what a command on two streams decided.
type Decision2[A any, EA proto.Message, B any, EB proto.Message] struct {
	t testing.TB
	// EventsA and EventsB are the events it decided for each stream, and
	// State the states after them.
	EventsA []EA
	EventsB []EB
	State   urdr.Both[A, B]
	// Err is its rejection as a client would get it, or nil.
	Err *connect.Error
}

// Decide2 is Decide for a command on two streams: givenA and givenB build
// each stream's state.
func Decide2[A urdr.State[A, EA], EA proto.Message, B urdr.State[B, EB], EB proto.Message, C proto.Message](t testing.TB,
	decide urdr.Decide2[A, EA, B, EB, C], givenA []EA, givenB []EB, cmd C) Decision2[A, EA, B, EB] {
	t.Helper()
	var state urdr.Both[A, B]
	for _, e := range givenA {
		state.A = state.A.Apply(e)
	}
	for _, e := range givenB {
		state.B = state.B.Apply(e)
	}
	ea, eb, err := decide(state, t.Context(), cmd)
	if err != nil {
		return Decision2[A, EA, B, EB]{t: t, State: state, Err: engine.Rejection(err)}
	}
	for _, e := range ea {
		state.A = state.A.Apply(e)
	}
	for _, e := range eb {
		state.B = state.B.Apply(e)
	}
	return Decision2[A, EA, B, EB]{t: t, EventsA: ea, EventsB: eb, State: state}
}

// Then fails the test unless the handler accepted the command and decided
// exactly the events for each stream.
func (d Decision2[A, EA, B, EB]) Then(wantA []EA, wantB []EB) Decision2[A, EA, B, EB] {
	d.t.Helper()
	if d.Err != nil {
		d.t.Fatalf("the command was rejected (%v), want it accepted", d.Err)
	}
	if diff := diffEvents(d.EventsA, wantA); diff != "" {
		d.t.Errorf("the first stream's events differ (-got +want):\n%s", diff)
	}
	if diff := diffEvents(d.EventsB, wantB); diff != "" {
		d.t.Errorf("the second stream's events differ (-got +want):\n%s", diff)
	}
	return d
}

// ThenRejected fails the test unless the handler rejected the command with
// the code.
func (d Decision2[A, EA, B, EB]) ThenRejected(code connect.Code) Decision2[A, EA, B, EB] {
	d.t.Helper()
	if d.Err == nil {
		d.t.Fatalf("the command was accepted, want it rejected with %v", code)
	}
	if d.Err.Code() != code {
		d.t.Errorf("the command was rejected with %v (%v), want %v", d.Err.Code(), d.Err.Message(), code)
	}
	return d
}

// Run runs the app's background work until the test ends.
func Run(t testing.TB, app *urdr.App) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() {
		app.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// SettleTimeout is how long Settle waits.
var SettleTimeout = 10 * time.Second

// Settle waits until every background projection and reactor of the app
// has passed every event stored so far and no scheduled command is
// overdue, so that the test can read their tables or check their side
// effects. It fails the test when a projection has stopped, or when that
// does not happen within SettleTimeout (e.g. a reaction keeps failing).
// The app must be running (Run).
func Settle(t testing.TB, app *urdr.App) {
	t.Helper()
	deadline := time.Now().Add(SettleTimeout)
	for {
		s, err := app.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range s.Projections {
			if p.Err != nil {
				t.Fatalf("projection %s stopped: %v", p.Name, p.Err)
			}
		}
		var waiting, failing []string
		for _, p := range append(s.Projections, s.Reactors...) {
			if p.Behind > 0 {
				waiting = append(waiting, fmt.Sprintf("%s (%d behind)", p.Name, p.Behind))
				if p.Err != nil {
					failing = append(failing, fmt.Sprintf("%s: %v", p.Name, p.Err))
				}
			}
		}
		if len(waiting) == 0 && s.Overdue == 0 {
			return
		}
		if time.Now().After(deadline) {
			if len(failing) > 0 {
				t.Fatalf("background work did not settle: %s", strings.Join(failing, "; "))
			}
			t.Fatalf("background work did not settle within %v: waiting on %s; %d scheduled commands overdue",
				SettleTimeout, strings.Join(waiting, ", "), s.Overdue)
		}
		select {
		case <-t.Context().Done():
			t.Fatal(errors.New("the test ended while settling"))
		case <-time.After(10 * time.Millisecond):
		}
	}
}
