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
	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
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

// stepsRecorded returns the names of the steps recorded for the reactor,
// in order.
func stepsRecorded(t *testing.T, db *pgxpool.Pool, reactor string) []string {
	t.Helper()
	rows, err := db.Query(t.Context(), `SELECT step_name FROM urdr_steps WHERE reactor = $1 ORDER BY shard, seq, step_name`, reactor)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

func TestARetriedReactionGoesOnAfterTheStepsDone(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var got receipts
	var mails atomic.Int32
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
			_, _, err = f.deposit.Send(ctx, r, depositReq(r.ID, int64(len(receipt.GetId()))))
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
	// Forgotten with the position that passed the event.
	if left := stepsRecorded(t, f.db, "billing"); len(left) != 0 {
		t.Errorf("the steps %q are still recorded once the reaction succeeded", left)
	}
}

func TestAStepsNameIsOneStepOfTheReaction(t *testing.T) {
	accountApps(t, testAStepsNameIsOneStepOfTheReaction)
}

func testAStepsNameIsOneStepOfTheReaction(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var got receipts
	var failed atomic.Bool
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
	if passed(t, f.db, "billing", res.Token) {
		t.Fatal("the reactor passed an event whose reaction did not end")
	}
	if left := stepsRecorded(t, f.db, "billing"); !slices.Equal(left, []string{"charge"}) {
		t.Fatalf("the steps recorded = %q, want the charge, recorded when it was done", left)
	}

	// The reactor in a new process, with multiple workers: the step is the
	// reactor's, whatever its workers.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var again payments
	urdr.ReactTo(urdr.NewReactor(app, "billing", urdr.WithWorkers(3)), accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
	if left := stepsRecorded(t, f.db, "billing"); len(left) != 0 {
		t.Errorf("the steps %q are still recorded once the reaction succeeded", left)
	}
}

func TestARetryOfASkippedEventGoesOnAfterItsSteps(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var pay payments
	var got receipts
	var down atomic.Bool
	down.Store(true)
	billing := urdr.NewReactor(f.app, "billing")
	urdr.ReactTo(billing, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
			receipt, err := urdr.StepResult(ctx, r, "charge", pay.charge)
			if err != nil {
				return err
			}
			got.add(receipt)
			if down.Load() {
				return urdr.Skip(errors.New("the ledger is down"))
			}
			return nil
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	// The steps of an event given up on stay.
	if left := stepsRecorded(t, f.db, "billing"); !slices.Equal(left, []string{"charge"}) {
		t.Fatalf("the steps recorded = %q, want the skipped event's charge", left)
	}
	// Skipped again: they stay.
	if err := billing.Retry(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if left := stepsRecorded(t, f.db, "billing"); !slices.Equal(left, []string{"charge"}) {
		t.Fatalf("the steps recorded = %q after a retry that skipped again, want the charge", left)
	}
	down.Store(false)
	if err := billing.Retry(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if n := pay.charges.Load(); n != 1 {
		t.Errorf("the account was charged %d times, want once", n)
	}
	if want := []string{"receipt-1", "receipt-1", "receipt-1"}; !slices.Equal(got.got(), want) {
		t.Errorf("the receipts = %q, want %q", got.got(), want)
	}
	if left := stepsRecorded(t, f.db, "billing"); len(left) != 0 {
		t.Errorf("the steps %q are still recorded once the retry succeeded", left)
	}
	if skipped, _, err := billing.Skipped(ctx, "", 100); err != nil || len(skipped) != 0 {
		t.Errorf("skipped = %+v, %v; want none", skipped, err)
	}
}

func TestAStepRecordedWithAnotherResultFailsTheReaction(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var pay payments
	var calls atomic.Int32
	billing := urdr.NewReactor(f.app, "billing")
	urdr.ReactTo(billing, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
			if calls.Add(1) == 1 {
				if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
					return err
				}
				return urdr.Skip(errors.New("the ledger is down"))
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
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	err = billing.Retry(ctx, res.Token)
	if err == nil || !strings.Contains(err.Error(), `step "charge" is recorded with a urdrtest.v1.Receipt, not a urdrtest.v1.OpenResponse`) {
		t.Errorf("Retry = %v, want the step's error", err)
	}
	if left := stepsRecorded(t, f.db, "billing"); !slices.Equal(left, []string{"charge"}) {
		t.Errorf("the steps recorded = %q, want the charge kept", left)
	}
}

func TestAStepsFunctionSendsNoCommand(t *testing.T) {
	t.Parallel()
	app := urdr.New(nil) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	r := urdr.NewReactor(app, "billing")
	var errs []error
	urdr.React(r, accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Step(ctx, re, "deposit", func(ctx context.Context) error {
			_, _, err := deposit.Send(ctx, re, depositReq(re.ID, 1))
			errs = append(errs, err, deposit.Schedule(ctx, re, "fee", feeDue, depositReq(re.ID, 1)), deposit.Cancel(ctx, re, "fee"))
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

// newBilling is a reactor that charges an opened account and then
// deposits a bonus named after the receipt, on an App with no store, for
// urdrtest.React.
func newBilling(pay *payments) (*urdr.Reactor, *urdr.Stream[Account, *testv1.AccountEvent]) {
	app := urdr.New(nil) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	r := urdr.NewReactor(app, "billing")
	urdr.ReactTo(r, accounts, (*testv1.AccountEvent).GetOpened, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
		_, _, err = deposit.Send(ctx, re, withID(depositReq(re.ID, 100), receipt.GetId()))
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
		if got.Err == nil || !strings.Contains(got.Err.Error(), `step "charge" is recorded with`) || len(got.Steps) != 0 {
			t.Errorf("with %s recorded, the reaction = %v, having run %q; want the step's error and none run", name, got.Err, got.Steps)
		}
	}
	if pay.charges.Load() != 0 {
		t.Errorf("%d charges, want none", pay.charges.Load())
	}
}

func TestAStepNeedsAName(t *testing.T) {
	t.Parallel()
	app := urdr.New(nil) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	r := urdr.NewReactor(app, "billing")
	urdr.React(r, accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Step(ctx, re, "", func(context.Context) error {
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
	app := urdr.New(nil) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	r := urdr.NewReactor(app, "billing")
	name := strings.Repeat("é", store.MaxStepName)
	urdr.React(r, accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if err := urdr.Step(ctx, re, name, func(context.Context) error { return nil }); err != nil {
			return err
		}
		return urdr.Step(ctx, re, name+"é", func(context.Context) error {
			t.Error("a step with too long a name ran")
			return nil
		})
	})
	got := urdrtest.React(t, r, accounts, accountEvent("1", opened))
	if connect.CodeOf(got.Err) != connect.CodeInvalidArgument || !slices.Equal(got.Steps, []string{name}) {
		t.Errorf("the reaction = %v, having run %d steps; want InvalidArgument for the longer name only", got.Err, len(got.Steps))
	}
}

func TestStepsOfOneReactionRunAtOnce(t *testing.T) { accountApps(t, testStepsOfOneReactionRunAtOnce) }

func testStepsOfOneReactionRunAtOnce(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var failed atomic.Bool
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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

func TestACauseNoReactorMadePanics(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]urdr.Cause{"nil": nil, "a zero Reaction": urdr.Reaction[*testv1.AccountEvent]{}} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("Step with the Cause did not panic")
				}
			}()
			_ = urdr.Step(t.Context(), c, "mail", func(context.Context) error { return nil })
		})
	}
}

func TestAStepIsTracedInsideItsReaction(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	var pay payments
	var failed atomic.Bool
	urdr.ReactTo(urdr.NewReactor(tr.app, "billing"), tr.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
	// A reactor that calls no step, beside it.
	urdr.React(urdr.NewReactor(tr.app, "bonus"), tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	res, err := tr.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)

	reactions := tr.named("urdr.react billing")
	if len(reactions) != 2 {
		t.Fatalf("%d urdr.react spans, want the failed reaction's and its retry's", len(reactions))
	}
	type step struct {
		outcome    string
		failed     bool
		statements []string
	}
	steps := func(reaction sdktrace.ReadOnlySpan, name string) []step {
		var out []step
		// The span is named for the reactor, and the step's name is an
		// attribute.
		for _, s := range tr.named("urdr.step billing") {
			if s.Parent().SpanID() != reaction.SpanContext().SpanID() || attr(s, "urdr.step").AsString() != name {
				continue
			}
			if attr(s, "urdr.reactor").AsString() != "billing" {
				t.Errorf("urdr.step billing has the attributes %v, want its reactor", s.Attributes())
			}
			out = append(out, step{attr(s, "urdr.outcome").AsString(), s.Status().Description != "", statementsUnder(tr, s)})
		}
		return out
	}
	check := func(what string, got []step, want step) {
		t.Helper()
		if len(got) != 1 || got[0].outcome != want.outcome || got[0].failed != want.failed || !slices.Equal(got[0].statements, want.statements) {
			t.Errorf("%s: the step's spans = %+v, want one like %+v", what, got, want)
		}
	}
	// The event's steps came with the round's read, so no step reads them:
	// a step that ran is written in one statement, a failed one writes
	// nothing and a replayed one costs no database call.
	check("the first try's charge", steps(reactions[0], "charge"), step{"ran", false, []string{"INSERT"}})
	check("the first try's mail", steps(reactions[0], "mail"), step{"ran", true, nil})
	check("the retry's charge", steps(reactions[1], "charge"), step{"replayed", false, nil})
	check("the retry's mail", steps(reactions[1], "mail"), step{"ran", false, []string{"INSERT"}})
	for _, reaction := range reactions {
		if got := statementsUnder(tr, reaction); len(got) != 0 {
			t.Errorf("urdr.react billing is the parent of the statements %q, want only its steps'", got)
		}
	}

	// The round that records a reaction with steps forgets them in its
	// transaction; the one of a reaction without steps does not delete steps.
	at := func(s sdktrace.ReadOnlySpan) bool {
		return attr(s, "urdr.event_key").AsString() == localToken(res.Token) && s.Status().Description == ""
	}
	for name, write := range map[string][]string{"billing": {"DELETE"}, "bonus": nil} {
		round := tr.spanWhere(t, "urdr.advance "+name, at)
		if got := statementsUnder(tr, round); !slices.Equal(got, []string{"batch start"}) {
			t.Errorf("the round of %s ran %q, want one batch", name, got)
			continue
		}
		batch := tr.spanWhere(t, "batch start", func(s sdktrace.ReadOnlySpan) bool {
			return s.Parent().SpanID() == round.SpanContext().SpanID()
		})
		if got, want := statementsUnder(tr, batch), reactorRound(write...); !slices.Equal(got, want) {
			t.Errorf("the round of %s sent %q, want %q", name, got, want)
		}
	}
	if got := statementsUnder(tr, tr.span(t, "urdr.react bonus")); len(got) != 0 {
		t.Errorf("a reaction without steps ran the statements %q", got)
	}
	if left := stepsRecorded(t, tr.db, "billing"); len(left) != 0 {
		t.Errorf("the steps %q are still recorded", left)
	}
}

// reactorRound is the statements of the one batch that is a reactor's commit
// transaction on store/postgres: the isolation level and the setting, the new
// position, and, for a reaction that writes, what it writes, the failure
// cleanup and the pause check, which the position's statement does itself
// for one that does not. PostgreSQL commits the batch, which has neither
// BEGIN nor COMMIT.
func reactorRound(write ...string) []string {
	if len(write) == 0 {
		return []string{"SET", "SELECT", "WITH"}
	}
	return slices.Concat([]string{"SET", "SELECT", "WITH"}, write, []string{"DELETE", "SELECT"})
}

// A call of a step's name made while the step's function runs in another
// goroutine waits for it: it returns what the first one recorded, or runs
// the function itself when the first one failed.
func TestAStepCalledWhileItRunsWaitsForIt(t *testing.T) {
	t.Parallel()
	// Two reactors need more connections than the default pool has.
	f := newFixtureOn(t, partitioned)
	type outcome struct {
		first, ended, waited, after error
		runs                        int32
	}
	// react has the reactor call its step from two goroutines at once,
	// the first one's function failing when fails says so, and passes
	// what each call returned to out.
	react := func(name string, fails bool, out chan<- outcome) {
		var runs atomic.Int32
		urdr.ReactTo(urdr.NewReactor(f.app, name), f.accounts, (*testv1.AccountEvent).GetOpened,
			func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
				started, release := make(chan struct{}), make(chan struct{})
				fn := func(context.Context) error {
					if runs.Add(1) > 1 {
						return nil
					}
					close(started)
					<-release
					if fails {
						return errors.New("the mail server is down")
					}
					return nil
				}
				first := make(chan error, 1)
				go func() { first <- urdr.Step(ctx, r, "mail", fn) }()
				<-started
				// A call whose context ends while it waits returns without
				// running the function: here it has ended already, and the
				// first call still runs.
				ended, cancel := context.WithCancel(ctx)
				cancel()
				var o outcome
				o.ended = urdr.Step(ended, r, "mail", fn)
				// The third call waits: the first is released only once it
				// is waiting, which it is when it asks for its context's
				// Done.
				waiting := &doneSignal{Context: ctx, called: make(chan struct{})}
				waited := make(chan error, 1)
				go func() { waited <- urdr.Step(waiting, r, "mail", fn) }()
				<-waiting.called
				close(release)
				o.first, o.waited = <-first, <-waited
				o.after = urdr.Step(ctx, r, "mail", fn)
				o.runs = runs.Load()
				out <- o
				return nil
			})
	}
	mailed, faxed := make(chan outcome, 1), make(chan outcome, 1)
	react("mailer", false, mailed)
	react("faxer", true, faxed)
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)

	o := <-mailed
	if !errors.Is(o.ended, context.Canceled) {
		t.Errorf("a call whose context ended while the step ran = %v, want context.Canceled", o.ended)
	}
	if o.first != nil || o.waited != nil || o.after != nil || o.runs != 1 {
		t.Errorf("the calls = %v, %v, %v with %d runs; want the function run once, by the first", o.first, o.waited, o.after, o.runs)
	}
	o = <-faxed
	if !errors.Is(o.ended, context.Canceled) {
		t.Errorf("a call whose context ended while the step ran = %v, want context.Canceled", o.ended)
	}
	if o.first == nil || o.waited != nil || o.after != nil || o.runs != 2 {
		t.Errorf("the calls = %v, %v, %v with %d runs; want the first to fail and the next to run the function again", o.first, o.waited, o.after, o.runs)
	}
}

// doneSignal is a context that tells, by closing called, when a call
// first asks for its Done: a step's call does once it waits for another.
type doneSignal struct {
	context.Context
	once   sync.Once
	called chan struct{}
}

func (d *doneSignal) Done() <-chan struct{} {
	d.once.Do(func() { close(d.called) })
	return d.Context.Done()
}

// A step called with its own name inside its function, which would wait
// for itself, fails as FailedPrecondition instead, without running the
// function again; another step inside it runs.
func TestAStepInsideItselfFails(t *testing.T) { accountApps(t, testAStepInsideItselfFails) }

func testAStepInsideItselfFails(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	var inner, other error
	var runs atomic.Int32
	urdr.ReactTo(urdr.NewReactor(f.app, "mailer"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
			return urdr.Step(ctx, r, "mail", func(ctx context.Context) error {
				runs.Add(1)
				inner = urdr.Step(ctx, r, "mail", func(context.Context) error { return nil })
				other = urdr.Step(ctx, r, "fax", func(context.Context) error { return nil })
				return nil
			})
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if connect.CodeOf(inner) != connect.CodeFailedPrecondition {
		t.Errorf("a step inside itself = %v, want FailedPrecondition", inner)
	}
	if other != nil || runs.Load() != 1 {
		t.Errorf("another step inside it = %v with the outer one run %d times, want nil and once", other, runs.Load())
	}
}

// The steps of an event the reactor gave up on, whether an operator
// skipped it or the reactor gave up on its own, stay recorded, and a
// Retry goes on after them.
func TestAnEventGivenUpOnKeepsItsStepsForItsRetry(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"SkipFailed", "WithGiveUpAfter"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			var pay payments
			var down atomic.Bool
			down.Store(true)
			var opts []urdr.ReactorOption
			if how == "WithGiveUpAfter" {
				opts = append(opts, urdr.WithGiveUpAfter(time.Millisecond))
			}
			billing := urdr.NewReactor(f.app, "billing", opts...)
			urdr.ReactTo(billing, f.accounts, (*testv1.AccountEvent).GetOpened,
				func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
					if _, err := urdr.StepResult(ctx, r, "charge", pay.charge); err != nil {
						return err
					}
					if down.Load() {
						return errors.New("the ledger is down")
					}
					return nil
				})
			f.migrate(t)
			urdrtest.Run(t, f.app)
			res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
			if err != nil {
				t.Fatal(err)
			}
			if how == "SkipFailed" {
				key := res.Token
				eventually(t, "the reactor fails on the event", func() bool { return reactor(t, f.app, "billing").Failing == key })
				if err := billing.SkipFailed(ctx, key); err != nil {
					t.Fatal(err)
				}
			}
			eventually(t, "the reactor gives up on the event", func() bool {
				skipped, _, err := billing.Skipped(ctx, "", 100)
				if err != nil {
					t.Fatal(err)
				}
				return len(skipped) == 1
			})
			urdrtest.Settle(t, f.app)
			if left := stepsRecorded(t, f.db, "billing"); !slices.Equal(left, []string{"charge"}) {
				t.Fatalf("the steps recorded = %q, want the skipped event's charge", left)
			}
			down.Store(false)
			if err := billing.Retry(ctx, res.Token); err != nil {
				t.Fatal(err)
			}
			if n := pay.charges.Load(); n != 1 {
				t.Errorf("the account was charged %d times, want once", n)
			}
			if left := stepsRecorded(t, f.db, "billing"); len(left) != 0 {
				t.Errorf("the steps %q are still recorded once the retry succeeded", left)
			}
		})
	}
}

// A reaction that does a step and changes a timer stores both: the
// timer change and the step's deletion go in the transaction of its
// position, and a try that failed stored neither the timer nor lost the
// step.
func TestAReactionWithStepsAndTimersStoresBoth(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var pay payments
	var failed atomic.Bool
	due := time.Now().Add(time.Hour)
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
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
	var timers int
	if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM urdr_schedule`).Scan(&timers); err != nil {
		t.Fatal(err)
	}
	if timers != 1 {
		t.Errorf("%d commands scheduled, want the reaction's timer", timers)
	}
	if left := stepsRecorded(t, f.db, "billing"); len(left) != 0 {
		t.Errorf("the steps %q are still recorded once the reaction succeeded", left)
	}
}

// Send, Schedule and Cancel fail in a step's function as the reactor
// runs it, not only in urdrtest.React: FailedPrecondition, which fails
// the reaction, so that it is retried.
func TestSendInAStepsFunctionFailsTheReaction(t *testing.T) {
	accountApps(t, testSendInAStepsFunctionFailsTheReaction)
}

func testSendInAStepsFunctionFailsTheReaction(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	var errs []error
	var tries atomic.Int32
	urdr.ReactTo(urdr.NewReactor(f.app, "billing"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
			return urdr.Step(ctx, r, "deposit", func(ctx context.Context) error {
				if tries.Add(1) > 1 {
					return nil
				}
				_, _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 1))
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
