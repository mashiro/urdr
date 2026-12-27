package urdr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// wantOpen tells whether the Cell takes the events of the accounts.
func (r *deployment) wantOpen(t *testing.T, id string) {
	t.Helper()
	if _, err := r.open.Execute(t.Context(), openReq(id, id+"@x")); err != nil {
		t.Fatalf("the events are not open: %v", err)
	}
	at, err := r.cell.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil || at.GetState().GetOperationId() != "" || len(at.GetState().GetClosed()) != 0 {
		t.Fatal(at, err)
	}
}

// emailChanged is an event of a release that this one does not know.
func emailChanged(id string, permit *v.EmissionPermit) *v.CommitDecisionRequest {
	data := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), []byte("\x0a\x03a@x"))
	return v.CommitDecisionRequest_builder{StreamType: "account", StreamId: id, Command: "c", CommandId: "k", Emission: permit,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "email_changed", EventNumber: 99, Data: data}.Build()}}.Build()
}

// extendAccountEvents registers field 99 as a later release would.
func extendAccountEvents(t *testing.T, cell urdr.Cell, ignorable bool) *v.EmissionPermit {
	t.Helper()
	ctx := t.Context()
	at, err := cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	later := proto.CloneOf(at.GetContract())
	for _, typ := range later.GetTypes() {
		if typ.GetStreamType() == "account" {
			typ.SetCases(append(typ.GetCases(), v.EmissionCase_builder{Number: 99, Name: "email_changed", Ignorable: ignorable}.Build()))
		}
	}
	out, err := cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: at.GetSourceEpoch(), Declared: later}.Build())
	if err != nil {
		t.Fatal(err)
	}
	permits := emission.Permits(at.GetSourceEpoch(), out.GetState(), later)
	return permits["account"]
}

// endingRead ends the context of its caller at the first read of the contract
// after the Cell has answered with a failure that seen accepts.
type endingRead struct {
	urdr.Cell
	seen func(*v.DeliveryFailure) bool
	end  context.CancelFunc
	was  atomic.Bool
}

func (c *endingRead) ReadFailure(ctx context.Context, r *v.ReadFailureRequest) (*v.ReadFailureResponse, error) {
	out, err := c.Cell.ReadFailure(ctx, r)
	if err == nil && c.seen(out.GetFailure()) {
		c.was.Store(true)
	}
	return out, err
}

func (c *endingRead) ReadEmission(ctx context.Context, r *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error) {
	if c.was.Swap(false) {
		c.end()
		return nil, ctx.Err()
	}
	return c.Cell.ReadEmission(ctx, r)
}

// A required handler that stores events of the stream type whose upcaster
// changes cannot finish while they are closed. The change says so. Aborting it
// lets the handler go on, and then another operation succeeds.
func TestAbortingAChangeThatWaitsForItself(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		ending, cancel := context.WithCancel(ctx)
		defer cancel()
		release := func(upcast bool) *deployment {
			r := open(func(c urdr.Cell) urdr.Cell {
				if !upcast {
					return c
				}
				return &endingRead{Cell: c, end: cancel, seen: func(f *v.DeliveryFailure) bool {
					return strings.Contains(f.GetError(), "is closed while the emission contract changes")
				}}
			})
			receipts := urdr.NewAction(r.app, "receipts", urdr.WithRequiredProcessing())
			urdr.On(receipts, r.accounts, (*testv1.AccountEvent).GetMoneyIn, "send-receipt", func(ctx context.Context, a urdr.ActionContext, _ *testv1.MoneyIn) error {
				_, err := r.deposit.Execute(ctx, withID(depositReq(a.ID, 1), "book"))
				if err == nil {
					r.note(a.ID)
				}
				return err
			})
			if upcast {
				r.accounts.Upcast("v1", centsInPlace)
			}
			return r
		}
		old := release(false)
		money := old.moneyIn()
		old.migrate(t)
		if err := money(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		next := release(true)
		change, err := ops.BeginEmissionChange(ctx, next.app, "v1")
		if err != nil {
			t.Fatal(err)
		}
		run(t, old.app)
		err = change.Complete(ending)
		if !errors.Is(err, context.Canceled) || connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatal("the change did not wait:", err)
		}
		if !strings.Contains(err.Error(), `"receipts" fails at account-a version 1: `) || !strings.Contains(err.Error(), "is closed while the emission contract changes") {
			t.Fatal("the error does not say why the handler fails:", err)
		}
		if got := old.notes(); len(got) != 0 {
			t.Fatal("the handler was done during the change:", got)
		}

		if err := ops.AbortEmissionChange(ctx, next.app, "v1"); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, old.app)
		if got := old.notes(); !slices.Equal(got, []string{"a"}) {
			t.Fatal("the handler did not go on after the abort:", got)
		}
		changeEmission(t, next.app, "v1-again")
		if res := deposit(t, next.fixture, "a", 1); res.State.Balance != 101+100 {
			t.Fatal("balance", res.State.Balance)
		}
	})
}

// answering replaces answers of the Cell to ActivateEmission.
type answering struct {
	urdr.Cell
	calls  atomic.Int32
	answer func(ctx context.Context, call int32, ask func() error) error
}

func (c *answering) ActivateEmission(ctx context.Context, r *v.ActivateEmissionRequest) (out *v.ActivateEmissionResponse, err error) {
	err = c.answer(ctx, c.calls.Add(1), func() error {
		out, err = c.Cell.ActivateEmission(ctx, r)
		return err
	})
	return out, err
}

// The server can end a call while the context of the caller goes on, because
// both count the same deadline or because of its own. The error is the same
// then as when the context of the caller ends.
func TestEndOfACompleteInTheServer(t *testing.T) {
	const waits, noAnswer, contention = "has not handled every event before the change", "did not answer", "storage outcome unresolved"
	after := func(n int32, last func(context.Context) error) func(context.Context, int32, func() error) error {
		return func(ctx context.Context, call int32, ask func() error) error {
			if call <= n {
				return ask()
			}
			return last(ctx)
		}
	}
	code := func(code connect.Code) func(context.Context) error {
		return func(context.Context) error { return connect.NewError(code, "") }
	}
	for name, test := range map[string]struct {
		answer     func(context.Context, int32, func() error) error
		code       connect.Code
		is         error
		says       []string
		saysNoneOf []string
	}{
		"deadline":          {after(2, code(connect.CodeDeadlineExceeded)), connect.CodeDeadlineExceeded, context.DeadlineExceeded, []string{`"receipts"`, waits, noAnswer}, nil},
		"canceled":          {after(2, code(connect.CodeCanceled)), connect.CodeCanceled, context.Canceled, []string{`"receipts"`, waits, noAnswer}, nil},
		"before any answer": {after(0, code(connect.CodeDeadlineExceeded)), connect.CodeDeadlineExceeded, context.DeadlineExceeded, nil, []string{"receipts", waits}},
		// The processing may have ended since. The change does not claim that it
		// still waits for it.
		"the reason has changed": {func(_ context.Context, call int32, ask func() error) error {
			switch call {
			case 1:
				return ask()
			case 2:
				return connect.NewError(connect.CodeUnavailable, contention)
			default:
				return connect.NewError(connect.CodeDeadlineExceeded, "")
			}
		}, connect.CodeDeadlineExceeded, context.DeadlineExceeded, []string{contention, noAnswer}, []string{"receipts", waits}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			db, another := testStore(t)
			open := func(cell urdr.Cell) *deployment {
				return &deployment{fixture: newFixtureFor(db, func() urdr.Cell { return cell })}
			}
			old := open(another())
			old.onMoney()
			old.migrate(t)
			if err := old.moneyIn()(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			next := open(&answering{Cell: another(), answer: test.answer})
			next.onMoney()
			next.accounts.Upcast("v1", centsInPlace)
			change, err := ops.BeginEmissionChange(ctx, next.app, "v1")
			if err != nil {
				t.Fatal(err)
			}
			err = change.Complete(ctx)
			if connect.CodeOf(err) != test.code || !errors.Is(err, test.is) {
				t.Errorf("%v has the code %v", err, connect.CodeOf(err))
			}
			for _, what := range test.says {
				if !strings.Contains(err.Error(), what) {
					t.Errorf("%q does not say %q", err, what)
				}
			}
			for _, what := range test.saysNoneOf {
				if strings.Contains(err.Error(), what) {
					t.Errorf("%q says %q", err, what)
				}
			}
			if err := ops.AbortEmissionChange(ctx, old.app, "v1"); err != nil {
				t.Error("the change has ended:", err)
			}
		})
	}
}
