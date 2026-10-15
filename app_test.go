package urdr_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	// The ledger passing an event shows Run has started.
	if err := ledger.Await(awaitCtx(t), deposits(t, f, 1).Position); err != nil {
		t.Fatal(err)
	}
	for what, fn := range map[string]func(){
		"a reactor": func() { urdr.NewReactor(f.app, "late") },
		"a handler": func() { urdr.On(ledger, f.accounts, projectLedger) },
		"an upcast": func() { f.accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent { return e }) },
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
	app := urdr.New(nil)
	v := panics(func() { urdr.NewStream[*pointerState, *testv1.AccountEvent](app, "pointer") })
	if v == nil || !strings.Contains(v.(string), "a pointer") {
		t.Errorf("panic = %v, want one about a pointer state", v)
	}
}
