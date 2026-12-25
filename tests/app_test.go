package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// panics returns what fn panicked with, or nil.
func panics(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

func TestRegisteringAfterRunPanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	f.migrate(t, ledgerTable)
	run(t, f.app)
	// The ledger passing an event shows Run has started.
	if err := ledger.Await(awaitCtx(t), deposits(t, f, 1).Token); err != nil {
		t.Fatal(err)
	}
	for what, fn := range map[string]func(){
		"a reactor": func() { urdr.NewReactor(f.app, "late") },
		"a handler": func() { urdr.Observe(ledger, f.accounts, ledgerWriter(f.db)) },
		"an upcast": func() { f.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent { return e }) },
		"a stream":  func() { urdr.NewStream[Account, *testv1.AccountEvent](f.app, "late") },
		"a command": func() {
			urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
				func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil })
		},
	} {
		if v := panics(fn); v == nil || !strings.Contains(fmt.Sprint(v), "after Run started") {
			t.Errorf("registering %s after Run: panic = %v, want one saying Run started", what, v)
		}
	}
}

type pointerState struct{}

func (p *pointerState) Apply(*testv1.AccountEvent) *pointerState { return p }

func TestAPointerStatePanics(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	v := panics(func() { urdr.NewStream[*pointerState, *testv1.AccountEvent](app, "pointer") })
	if v == nil || !strings.Contains(v.(string), "zero value is nil") {
		t.Errorf("panic = %v, want one about a pointer state", v)
	}
}

// A reactor's partitions record under its name followed by "#", so a
// reactor whose name holds one could be taken for a
// partition of another reactor: pausing that one would forget its
// failure.
func TestANameHoldingThePartitionsMarkerPanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	app := f.app
	for what, register := range map[string]func(){
		"a reactor": func() { urdr.NewReactor(app, "mail#") },
	} {
		if v := panics(register); v == nil || !strings.Contains(fmt.Sprint(v), "reserved character") {
			t.Errorf("registering %s whose name holds a #: panic = %v, want one saying so", what, v)
		}
	}
	// What was refused registered nothing: the names are free.
	if v := panics(func() { urdr.NewReactor(app, "mail") }); v != nil {
		t.Errorf("registering a reactor named for what is before the #: panic = %v", v)
	}
}

func TestUnregisteredStreamIsNotExposed(t *testing.T) {
	c := urdrtest.NewCluster()
	other := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(c), "account")
	app := urdr.New(c)
	for name, expose := range map[string]func(){
		"subscription": func() { urdr.NewEventService(app, other) },
		"admin":        func() { app.AdminHandler(urdr.AdminStreams(other)) },
		"relay":        func() { urdr.Publish(urdr.NewRelay(app, "publish", new(broker)), other) },
	} {
		if v := panics(expose); v == nil || !strings.Contains(fmt.Sprint(v), "not registered") {
			t.Errorf("%s panic = %v", name, v)
		}
	}
}
