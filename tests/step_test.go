package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// payments is a payment service a reaction charges: it counts its
// charges and gives each a receipt of its own.
type payments struct {
	charges atomic.Int32
}

func (p *payments) charge(context.Context) (*testv1.Receipt, error) {
	return testv1.Receipt_builder{Id: fmt.Sprintf("receipt-%d", p.charges.Add(1))}.Build(), nil
}

// receipts collects the receipts the reactions got, in order.
type receipts struct {
	mu  sync.Mutex
	ids []string
}

func (r *receipts) add(receipt *testv1.Receipt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, receipt.GetId())
}

func (r *receipts) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.ids)
}

// stepsRecorded returns the names of the steps recorded for a processing ID, in
// order.
func stepsRecorded(t *testing.T, c urdr.Cell, id string) []string {
	t.Helper()
	var names []string
	for j := range c.Shards() {
		err := cellstate.Walk(t.Context(), c, j, cellstate.ActionStepRoot(id), func(row *v.StateEntry) error {
			st := new(v.ActionStep)
			if err := proto.Unmarshal(row.GetValue(), st); err != nil {
				return err
			}
			names = append(names, st.GetName())
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(names)
	return names
}

// Settle observes the acknowledgement. The worker removes the steps
// afterwards, in a separate transaction.
func waitForStepCleanup(t *testing.T, c urdr.Cell, reactor string) {
	t.Helper()
	eventually(t, reactor+" removes its acknowledged steps", func() bool {
		return len(stepsRecorded(t, c, reactor)) == 0
	})
}

func TestARetriedReactionGoesOnAfterTheStepsDone(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var got receipts
	var mails atomic.Int32
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			receipt, err := urdr.StepResult(ctx, r, "charge", pay.charge)
			if err != nil {
				return err
			}
			got.add(receipt)
			// The mail server is down the first two times.
			if err := urdr.Step(ctx, r, "mail", func(context.Context) error {
				if mails.Add(1) < 3 {
					return errors.New("the mail server is down")
				}
				return nil
			}); err != nil {
				return err
			}
			// A command after the steps, which uses the first one's result.
			_, _, err = f.deposit.Send(ctx, r, "deposit", depositReq(r.ID, int64(len(receipt.GetId()))))
			return err
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)

	if n := pay.charges.Load(); n != 1 {
		t.Errorf("the account was charged %d times, want once: the step was done", n)
	}
	if want := []string{"receipt-1", "receipt-1", "receipt-1"}; !slices.Equal(got.got(), want) {
		t.Errorf("the reactions got the receipts %q, want the first one's each time: %q", got.got(), want)
	}
	if n := mails.Load(); n != 3 {
		t.Errorf("the mail was tried %d times, want 3: a failed step is done again", n)
	}
	if got := f.balance(t, "1"); got != int64(len("receipt-1")) {
		t.Errorf("balance = %d, want the one deposit of %d", got, len("receipt-1"))
	}
	waitForStepCleanup(t, f.cell, "billing/opened")
}

func TestAStepsNameIsOneStepOfTheReaction(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var got receipts
	var failed atomic.Bool
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			// A loop names its steps; a name called again is the same step.
			for _, name := range []string{"charge/a", "charge/b", "charge/a"} {
				receipt, err := urdr.StepResult(ctx, r, name, pay.charge)
				if err != nil {
					return err
				}
				got.add(receipt)
			}
			if !failed.Swap(true) {
				return errors.New("failed after the steps")
			}
			return nil
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if n := pay.charges.Load(); n != 2 {
		t.Errorf("%d charges, want one for each name", n)
	}
	once := []string{"receipt-1", "receipt-2", "receipt-1"}
	if want := slices.Concat(once, once); !slices.Equal(got.got(), want) {
		t.Errorf("the receipts = %q, want %q", got.got(), want)
	}
}

func TestAProcessStartedAfterAStepGoesOnAfterIt(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	var pay payments
	var got receipts
	charged := make(chan struct{})
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			receipt, err := urdr.StepResult(ctx, r, "charge", pay.charge)
			if err != nil {
				return err
			}
			got.add(receipt)
			// The process stops here, before the reaction ends: its
			// position is not recorded.
			close(charged)
			<-ctx.Done()
			return ctx.Err()
		})
	f.migrate(t)
	stop := runContext(ctx, t, f.app)
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	<-charged
	stop()
	if passed(t, f.cell, "billing", res.Token) {
		t.Fatal("the group passed an event whose reaction did not end")
	}
	if left := stepsRecorded(t, f.cell, "billing/opened"); !slices.Equal(left, []string{"charge"}) {
		t.Fatalf("the steps recorded = %q, want the charge, recorded when it was done", left)
	}

	// The group in a new process, with multiple workers: the step is the
	// group's, whatever its workers.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var again payments
	urdr.On(urdr.NewAction(app, "billing", urdr.WithWorkers(3)), accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			receipt, err := urdr.StepResult(ctx, r, "charge", again.charge)
			if err != nil {
				return err
			}
			got.add(receipt)
			return nil
		})
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if n := pay.charges.Load() + again.charges.Load(); n != 1 {
		t.Errorf("the account was charged %d times, want once", n)
	}
	if want := []string{"receipt-1", "receipt-1"}; !slices.Equal(got.got(), want) {
		t.Errorf("the receipts = %q, want the first process's in both: %q", got.got(), want)
	}
	waitForStepCleanup(t, f.cell, "billing/opened")
}

func TestAStepRecordedWithAnotherResultFailsTheReaction(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var pay payments
	var calls atomic.Int32
	billing := urdr.NewAction(f.app, "billing")
	urdr.On(billing, f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			if calls.Add(1) == 1 {
				if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
					return err
				}
				return errors.New("the ledger is down")
			}
			// The next version of the application reads another result.
			_, err := urdr.StepResult(ctx, r, "charge", func(context.Context) (*testv1.OpenResponse, error) {
				t.Error("a step recorded with another result ran again")
				return nil, nil
			})
			return err
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction fails on the step", func() bool {
		err := billing.Err()
		return err != nil && strings.Contains(err.Error(), `the step "charge" was recorded with a result of type "urdrtest.v1.Receipt"`)
	})
	if left := stepsRecorded(t, f.cell, "billing/opened"); !slices.Equal(left, []string{"charge"}) {
		t.Errorf("the steps recorded = %q, want the charge kept", left)
	}
}

func TestAStepsFunctionSendsNoCommand(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster()) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	r := urdr.NewAction(app, "billing")
	var errs []error
	reacting.OnEvery(r, accounts, "billing", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		return urdr.Step(ctx, re.A, "deposit", func(ctx context.Context) error {
			_, _, err := deposit.Send(ctx, re.A, "deposit", depositReq(re.ID, 1))
			errs = append(errs, err, deposit.Schedule(ctx, re.A, "fee", feeDue, depositReq(re.ID, 1)), deposit.Cancel(ctx, re.A, "fee"))
			return errors.Join(errs...)
		})
	})
	got := urdrtest.React(t, r, accounts, accountEvent("1", opened))
	if got.Err == nil || len(urdrtest.Sent[*testv1.DepositRequest](got)) != 0 {
		t.Errorf("the reaction = %v, having sent %v; want it to fail and send nothing", got.Err, urdrtest.Sent[*testv1.DepositRequest](got))
	}
	for i, what := range []string{"Send", "Schedule", "Cancel"} {
		if errs[i] == nil || !strings.Contains(errs[i].Error(), what+" was called in a step's function") {
			t.Errorf("%s in a step's function = %v, want an error", what, errs[i])
		}
	}
}

// newBilling is a group that charges an opened account and then
// deposits a bonus named after the receipt, on an App with no store, for
// urdrtest.React.
func newBilling(pay *payments) (*urdr.Action, *urdr.Stream[Account, *testv1.AccountEvent]) {
	app := urdr.New(urdrtest.NewCluster()) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	r := urdr.NewAction(app, "billing")
	urdr.On(r, accounts, (*testv1.AccountEvent).GetOpened, "billing/opened", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Opened) error {
		receipt, err := urdr.StepResult(ctx, re, "charge", pay.charge)
		if err != nil {
			return err
		}
		if err := urdr.Step(ctx, re, "mail", func(context.Context) error { return nil }); err != nil {
			return err
		}
		// Called again in the reaction, the step is not done again.
		if _, err := urdr.StepResult(ctx, re, "charge", pay.charge); err != nil {
			return err
		}
		_, _, err = deposit.Send(ctx, re, "deposit", withID(depositReq(re.ID, 100), receipt.GetId()))
		return err
	})
	return r, accounts
}

func TestReactRunsAReactionsSteps(t *testing.T) {
	t.Parallel()
	var pay payments
	r, accounts := newBilling(&pay)
	got := urdrtest.React(t, r, accounts, accountEvent("1", opened))
	urdrtest.ThenSent(got, withID(depositReq("1", 100), "receipt-1"))
	if want := []string{"charge", "mail"}; !slices.Equal(got.Steps, want) {
		t.Errorf("the steps that ran = %q, want %q", got.Steps, want)
	}
	// Nothing is recorded: the next reaction to the event runs them again.
	got = urdrtest.React(t, r, accounts, accountEvent("1", opened))
	urdrtest.ThenSent(got, withID(depositReq("1", 100), "receipt-2"))
}

func TestReactReturnsTheStepsGivenAsRecorded(t *testing.T) {
	t.Parallel()
	var pay payments
	r, accounts := newBilling(&pay)
	// As when the reaction runs again after the charge was done.
	got := urdrtest.React(t, r, accounts, accountEvent("1", opened),
		urdrtest.RecordedResult("charge", testv1.Receipt_builder{Id: "receipt-0"}.Build()))
	urdrtest.ThenSent(got, withID(depositReq("1", 100), "receipt-0"))
	if want := []string{"mail"}; !slices.Equal(got.Steps, want) || pay.charges.Load() != 0 {
		t.Errorf("the steps that ran = %q with %d charges, want %q and no charge", got.Steps, pay.charges.Load(), want)
	}
	got = urdrtest.React(t, r, accounts, accountEvent("1", opened),
		urdrtest.RecordedResult("charge", testv1.Receipt_builder{Id: "receipt-0"}.Build()), urdrtest.Recorded("mail"))
	if got.Err != nil || len(got.Steps) != 0 {
		t.Errorf("the reaction = %v, having run the steps %q; want none run", got.Err, got.Steps)
	}
	// A step recorded with another result, or with none, fails the
	// reaction, as it does at runtime.
	for name, opt := range map[string]urdrtest.ReactOption{
		"another result": urdrtest.RecordedResult("charge", testv1.OpenResponse_builder{AccountId: "1"}.Build()),
		"no result":      urdrtest.Recorded("charge"),
	} {
		got = urdrtest.React(t, r, accounts, accountEvent("1", opened), opt)
		if got.Err == nil || !strings.Contains(got.Err.Error(), `step "charge" was recorded with`) || len(got.Steps) != 0 {
			t.Errorf("with %s recorded, the reaction = %v, having run %q; want the step's error and none run", name, got.Err, got.Steps)
		}
	}
	if pay.charges.Load() != 0 {
		t.Errorf("%d charges, want none", pay.charges.Load())
	}
}

func TestAStepNeedsAName(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster()) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	r := urdr.NewAction(app, "billing")
	reacting.OnEvery(r, accounts, "billing", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		return urdr.Step(ctx, re.A, "", func(context.Context) error {
			t.Error("a step with no name ran")
			return nil
		})
	})
	if got := urdrtest.React(t, r, accounts, accountEvent("1", opened)); connect.CodeOf(got.Err) != connect.CodeInvalidArgument {
		t.Errorf("a step with no name = %v, want InvalidArgument", got.Err)
	}
}

func TestAStepsNameFitsEveryAdapter(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster()) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	r := urdr.NewAction(app, "billing")
	name := strings.Repeat("é", 256)
	reacting.OnEvery(r, accounts, "billing", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if err := urdr.Step(ctx, re.A, name, func(context.Context) error { return nil }); err != nil {
			return err
		}
		return urdr.Step(ctx, re.A, name+"é", func(context.Context) error {
			t.Error("a step with too long a name ran")
			return nil
		})
	})
	got := urdrtest.React(t, r, accounts, accountEvent("1", opened))
	if connect.CodeOf(got.Err) != connect.CodeInvalidArgument || !slices.Equal(got.Steps, []string{name}) {
		t.Errorf("the reaction = %v, having run %d steps; want InvalidArgument for the longer name only", got.Err, len(got.Steps))
	}
}

func TestStepsOfOneReactionRunAtOnce(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var failed atomic.Bool
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			var wg sync.WaitGroup
			errs := make([]error, 8)
			for i := range errs {
				wg.Go(func() {
					_, errs[i] = urdr.StepResult(ctx, r, fmt.Sprintf("charge/%d", i), pay.charge)
				})
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				return err
			}
			if !failed.Swap(true) {
				return errors.New("failed after the steps")
			}
			return nil
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if n := pay.charges.Load(); n != 8 {
		t.Errorf("%d charges, want each of the 8 steps' once", n)
	}
}

func TestAStepNeedsTheContextOfAHandler(t *testing.T) {
	t.Parallel()
	err := urdr.Step(t.Context(), urdr.ActionContext{}, "mail", func(context.Context) error {
		t.Error("the step ran")
		return nil
	})
	wantCode(t, err, connect.CodeFailedPrecondition)
}

func TestAStepIsTracedInsideItsReaction(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	var pay payments
	var failed atomic.Bool
	urdr.On(urdr.NewAction(tr.app, "billing"), tr.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
				return err
			}
			return urdr.Step(ctx, r, "mail", func(context.Context) error {
				if !failed.Swap(true) {
					return errors.New("the mail server is down")
				}
				return nil
			})
		})
	// A group that calls no step, beside it.
	reacting.OnEvery(urdr.NewAction(tr.app, "bonus"), tr.accounts, "bonus", func(context.Context, reacting.Event[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	_, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	reactions := tr.named("urdr.react billing")
	if len(reactions) != 2 {
		t.Fatalf("%d urdr.react spans, want the failed reaction's and its retry's", len(reactions))
	}
	type step struct {
		outcome string
		failed  bool
	}
	steps := func(reaction sdktrace.ReadOnlySpan, name string) []step {
		var out []step
		// The span is named for the group, and the step's name is an
		// attribute.
		for _, s := range tr.named("urdr.step billing") {
			if s.Parent().SpanID() != reaction.SpanContext().SpanID() || attr(s, "urdr.step").AsString() != name {
				continue
			}
			if attr(s, "urdr.reactor").AsString() != "billing" {
				t.Errorf("urdr.step billing has the attributes %v, want its group", s.Attributes())
			}
			out = append(out, step{attr(s, "urdr.outcome").AsString(), s.Status().Description != ""})
		}
		return out
	}
	check := func(what string, got []step, want step) {
		t.Helper()
		if len(got) != 1 || got[0].outcome != want.outcome || got[0].failed != want.failed {
			t.Errorf("%s: the step's spans = %+v, want one like %+v", what, got, want)
		}
	}
	check("the first try's charge", steps(reactions[0], "charge"), step{"ran", false})
	check("the first try's mail", steps(reactions[0], "mail"), step{"ran", true})
	check("the retry's charge", steps(reactions[1], "charge"), step{"replayed", false})
	check("the retry's mail", steps(reactions[1], "mail"), step{"ran", false})
	waitForStepCleanup(t, tr.cell, "billing/opened")
}

// A step that is called while it runs fails and does not run its function
// again. Once the first call is over, the next one gets its result, or tries
// again after a failure.
func TestAStepCalledWhileItRunsFails(t *testing.T) {
	t.Parallel()
	for name, fails := range map[string]bool{"done": false, "failed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			type outcome struct {
				first, during, after error
				runs                 int32
			}
			out := make(chan outcome, 1)
			urdr.On(urdr.NewAction(f.app, "mailer"), f.accounts, (*testv1.AccountEvent).GetOpened, "mail", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				var o outcome
				started, release, first := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				mail := func(context.Context) error {
					if atomic.AddInt32(&o.runs, 1) > 1 {
						return nil
					}
					close(started)
					<-release
					if fails {
						return errors.New("the mail server is down")
					}
					return nil
				}
				go func() { first <- urdr.Step(ctx, a, "mail", mail) }()
				<-started
				o.during = urdr.Step(ctx, a, "mail", mail)
				close(release)
				o.first = <-first
				o.after = urdr.Step(ctx, a, "mail", mail)
				out <- o
				return nil
			})
			f.migrate(t)
			urdrtest.Run(t, f.app)
			if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
				t.Fatal(err)
			}
			urdrtest.Settle(t, f.app)
			o := <-out
			wantCode(t, o.during, connect.CodeAborted)
			runs := int32(1)
			if fails {
				runs = 2
			}
			if (o.first != nil) != fails || o.after != nil || o.runs != runs {
				t.Errorf("the calls = %v and %v with %d runs, want %d", o.first, o.after, o.runs, runs)
			}
		})
	}
}

// The function of a step runs no other step. A replay would not run it.
func TestAStepInsideAStepFails(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var inner, other error
	urdr.On(urdr.NewAction(f.app, "mailer"), f.accounts, (*testv1.AccountEvent).GetOpened, "mail",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			return urdr.Step(ctx, a, "mail", func(ctx context.Context) error {
				inner = urdr.Step(ctx, a, "mail", func(context.Context) error { return nil })
				other = urdr.Step(ctx, a, "fax", func(context.Context) error { return nil })
				return nil
			})
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	wantCode(t, inner, connect.CodeFailedPrecondition)
	wantCode(t, other, connect.CodeFailedPrecondition)
}

// The steps of a skipped event are removed once the group has passed it, like
// those of a handled one, whoever gave up on it.
func TestASkippedEventLosesItsSteps(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"Skip", "SkipFailed", "WithGiveUpAfter"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			var pay payments
			var opts []urdr.GroupOption
			if how == "WithGiveUpAfter" {
				opts = append(opts, urdr.WithGiveUpAfter(time.Millisecond))
			}
			billing := urdr.NewAction(f.app, "billing", opts...)
			urdr.On(billing, f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
				func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
					if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
						return err
					}
					if how == "Skip" {
						return urdr.Skip(errors.New("the ledger refuses it"))
					}
					return errors.New("the ledger is down")
				}, urdr.WithOptionalProcessing())
			f.migrate(t)
			urdrtest.Run(t, f.app)
			res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
			if err != nil {
				t.Fatal(err)
			}
			if how == "SkipFailed" {
				key := endOf(t, res.Token)
				eventually(t, "the group fails on the event", func() bool { return reactor(t, f.app, "billing").Failing == key })
				if err := ops.SkipFailed(ctx, billing, key); err != nil {
					t.Fatal(err)
				}
			}
			if err := billing.Await(ctx, res.Token); err != nil {
				t.Fatal(err)
			}
			waitForStepCleanup(t, f.cell, "billing/opened")
			if n := pay.charges.Load(); n != 1 {
				t.Errorf("the account was charged %d times, want once", n)
			}
		})
	}
}

// The retry reuses the recorded charge and schedules one timer.
// The worker removes the charge after acknowledging the event.
func TestAReactionWithStepsAndTimersStoresBoth(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var failed atomic.Bool
	due := time.Now().Add(time.Hour)
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
				return err
			}
			if err := f.deposit.Schedule(ctx, r, "fee/"+r.ID, due, depositReq(r.ID, 1)); err != nil {
				return err
			}
			if !failed.Swap(true) {
				return errors.New("failed after the step and the timer")
			}
			return nil
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if n := pay.charges.Load(); n != 1 {
		t.Errorf("the account was charged %d times, want once", n)
	}
	timers := scheduled(t, f)
	if timers != 1 {
		t.Errorf("%d commands scheduled, want the reaction's timer", timers)
	}
	waitForStepCleanup(t, f.cell, "billing/opened")
}

// Send, Schedule and Cancel fail in a step's function as the group
// runs it, not only in urdrtest.React: FailedPrecondition, which fails
// the reaction, so that it is retried.
func TestSendInAStepsFunctionFailsTheReaction(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var errs []error
	var tries atomic.Int32
	urdr.On(urdr.NewAction(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
			return urdr.Step(ctx, r, "deposit", func(ctx context.Context) error {
				if tries.Add(1) > 1 {
					return nil
				}
				_, _, err := f.deposit.Send(ctx, r, "deposit", depositReq(r.ID, 1))
				errs = append(errs, err, f.deposit.Schedule(ctx, r, "fee", time.Now().Add(time.Hour), depositReq(r.ID, 1)), f.deposit.Cancel(ctx, r, "fee"))
				return errors.Join(errs...)
			})
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if len(errs) != 3 {
		t.Fatalf("the step's function returned %d errors, want 3: %v", len(errs), errs)
	}
	for i, what := range []string{"Send", "Schedule", "Cancel"} {
		if connect.CodeOf(errs[i]) != connect.CodeFailedPrecondition || !strings.Contains(errs[i].Error(), what+" was called in a step's function") {
			t.Errorf("%s in a step's function = %v, want FailedPrecondition", what, errs[i])
		}
	}
	if n := tries.Load(); n != 2 {
		t.Errorf("the step ran %d times, want twice: the failed try recorded nothing", n)
	}
	if got := f.balance(t, "1"); got != 0 {
		t.Errorf("balance = %d, want no deposit", got)
	}
}

func TestActionUsesFirstStepResult(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	a := urdr.NewAction(f.app, "payments")
	var pay payments
	var got receipts
	var tries atomic.Int32
	var mails atomic.Int32
	for _, id := range []string{"invoice", "notify"} {
		urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, id, func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			receipt, err := urdr.StepResult(ctx, a, "charge", pay.charge)
			if err != nil {
				return err
			}
			got.add(receipt)
			receipt, err = urdr.StepResult(ctx, a, "charge", pay.charge, urdr.WithStepItem(""))
			if err != nil {
				return err
			}
			got.add(receipt)
			if err := urdr.Step(ctx, a, "mail", func(context.Context) error { mails.Add(1); return nil }); err != nil {
				return err
			}
			if id == "notify" && tries.Add(1) == 1 {
				return errors.New("retry the whole event")
			}
			return nil
		})
	}
	f.migrate(t)
	out, err := f.deposit.Execute(ctx, depositReq("x", 1))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, f.app)
	if err := a.Await(ctx, out.Token); err != nil {
		t.Fatal(err, a.Err())
	}
	expected := []string{"receipt-1", "receipt-2", "receipt-3", "receipt-4"}
	if !slices.Equal(got.got(), append(expected, expected...)) || mails.Load() != 2 || pay.charges.Load() != 4 {
		t.Fatal(got.got(), mails.Load(), pay.charges.Load())
	}
}
