package urdr_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// register is a payment system that knows its charges by their key.
type register struct{ charges, asked atomic.Int32 }

func (p *register) charge(string) string  { p.charges.Add(1); return "receipt" }
func (p *register) receipt(string) string { p.asked.Add(1); return "receipt" }

// stepRelease runs the step "charge" as one release does. It returns the ID of
// the charge that the handler goes on with, or an empty one if it needs none.
type stepRelease func(ctx context.Context, a urdr.ActionContext, p *register) (string, error)

func byStep(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	return "", urdr.Step(ctx, a, "charge", func(context.Context) error { p.charge(a.Effect("charge")); return nil })
}

func byReceipt(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	r, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.Receipt, error) {
		return testv1.Receipt_builder{Id: p.charge(a.Effect("charge"))}.Build(), nil
	})
	return r.GetId(), err
}

// byOpened has the field of byReceipt under another name.
func byOpened(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	r, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.Opened, error) {
		return testv1.Opened_builder{Email: p.charge(a.Effect("charge"))}.Build(), nil
	})
	return r.GetEmail(), err
}

// byRenamed is byOpened after the step was renamed.
func byRenamed(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	r, err := urdr.StepResult(ctx, a, "payment", func(context.Context) (*testv1.Opened, error) {
		return testv1.Opened_builder{Email: p.charge(a.Effect("payment"))}.Build(), nil
	})
	return r.GetEmail(), err
}

// byConvertedOpened goes on with another message than the one that is recorded.
func byConvertedOpened(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	recorded, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.Receipt, error) {
		charged := testv1.Opened_builder{Email: p.charge(a.Effect("charge"))}.Build()
		return testv1.Receipt_builder{Id: charged.GetEmail()}.Build(), nil
	})
	if err != nil {
		return "", err
	}
	charged := testv1.Opened_builder{Email: recorded.GetId()}.Build()
	return charged.GetEmail(), nil
}

// byAccount leaves the balance out, which byAccountWithBalance has added.
func byAccount(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	r, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.GetAccountResponse, error) {
		return testv1.GetAccountResponse_builder{Email: p.charge(a.Effect("charge"))}.Build(), nil
	})
	return r.GetEmail(), err
}

func byAccountWithBalance(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	r, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.GetAccountResponse, error) {
		return testv1.GetAccountResponse_builder{Email: p.charge(a.Effect("charge")), Balance: 7}.Build(), nil
	})
	if err == nil && r.GetBalance() == 0 {
		// A former release recorded this one. The payment system knows the rest.
		p.receipt(a.Effect("charge"))
	}
	return r.GetEmail(), err
}

func byIgnoredReceipt(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	_, err := byReceipt(ctx, a, p)
	return "", err
}

func byStepAndReceipt(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	if _, err := byStep(ctx, a, p); err != nil {
		return "", err
	}
	r, err := urdr.StepResult(ctx, a, "receipt", func(context.Context) (*testv1.Receipt, error) {
		return testv1.Receipt_builder{Id: p.receipt(a.Effect("charge"))}.Build(), nil
	})
	return r.GetId(), err
}

// byEither also reads what a release recorded that changed the type.
func byEither(ctx context.Context, a urdr.ActionContext, p *register) (string, error) {
	return eitherOf(ctx, a, func() (string, error) { return p.charge(a.Effect("charge")), nil })
}

func eitherOf(ctx context.Context, a urdr.ActionContext, charge func() (string, error)) (string, error) {
	r, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.Receipt, error) {
		id, err := charge()
		return testv1.Receipt_builder{Id: id}.Build(), err
	})
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		return r.GetId(), err
	}
	// It runs only if there is no step at all. The error is of the charge then.
	other, err := urdr.StepResult(ctx, a, "charge", func(context.Context) (*testv1.Opened, error) { return nil, err })
	return other.GetEmail(), err
}

// billing registers the handler of a release on f. After the step it does what
// rest returns.
func billing(f *fixture, release stepRelease, p *register, rest func(ctx context.Context, id string, err error) error, group []urdr.GroupOption, opts ...urdr.ActionOption) *urdr.Action {
	action := urdr.NewAction(f.app, "billing", append(group, urdr.WithMaxBackoff(10*time.Millisecond))...)
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetOpened, "billing/opened",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			id, err := release(ctx, a, p)
			return rest(ctx, id, err)
		}, opts...)
	return action
}

var errNotYet = errors.New("the ledger is down")

// Each change keeps the message that a former release has recorded. Releases on
// both sides of it handle one event after the other, and at the same time.
func TestAReleaseChangesAStep(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]struct {
		former, next stepRelease
		// result tells which of them go on with the charge.
		formerResult, nextResult bool
	}{
		"another type":        {byReceipt, byConvertedOpened, true, true},
		"another field":       {byAccount, byAccountWithBalance, true, true},
		"no result any more":  {byReceipt, byIgnoredReceipt, true, false},
		"a result after none": {byStep, byStepAndReceipt, false, true},
	} {
		type side struct {
			run    stepRelease
			result bool
		}
		former, next := side{change.former, change.formerResult}, side{change.next, change.nextResult}
		for order, sides := range map[string][]side{
			"forward": {former, next}, "back": {next, former}, "forward and back": {former, next, former}, "back and forward": {next, former, next},
		} {
			t.Run(name+"/"+order, func(t *testing.T) {
				t.Parallel()
				ctx := awaitCtx(t)
				db, another := testStore(t)
				p := new(register)
				var opened urdr.Result[Account]
				for i, s := range sides {
					f := newFixtureFor(db, another)
					last := i == len(sides)-1
					seen := make(chan error, 1)
					action := billing(f, s.run, p, func(_ context.Context, id string, err error) error {
						if err == nil && s.result != (id == "receipt") {
							err = errors.New("the release goes on with " + id)
						}
						select {
						case seen <- err:
						default:
						}
						if last {
							return err
						}
						return cmp.Or(err, errNotYet)
					}, nil)
					f.migrate(t)
					if i == 0 {
						var err error
						if opened, err = f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
							t.Fatal(err)
						}
					}
					stop := run(t, f.app)
					if err := answer(ctx, seen); err != nil {
						t.Fatalf("release %d: %v", i, err)
					}
					if last {
						if err := action.Await(ctx, opened.Token); err != nil {
							t.Fatal(err, action.Err())
						}
					}
					stop()
				}
				if n := p.charges.Load(); n != 1 {
					t.Errorf("the account was charged %d times", n)
				}
			})
		}
		t.Run(name+"/overlapping", func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			db, another := testStore(t)
			p := new(register)
			var runs [2]atomic.Int32
			var fixtures [2]*fixture
			for i, s := range []side{former, next} {
				f := newFixtureFor(db, another)
				fixtures[i] = f
				billing(f, s.run, p, func(_ context.Context, id string, err error) error {
					if err != nil || s.result != (id == "receipt") {
						t.Errorf("release %d goes on with %q, %v", i, id, err)
					}
					runs[i].Add(1)
					// Until both releases have seen the event.
					if runs[0].Load() == 0 || runs[1].Load() == 0 {
						return errNotYet
					}
					return nil
				}, nil)
				f.migrate(t)
				run(t, f.app)
			}
			if _, err := fixtures[0].open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
				t.Fatal(err)
			}
			urdrtest.Settle(t, fixtures[0].app)
			if n := p.charges.Load(); n != 1 {
				t.Errorf("the account was charged %d times", n)
			}
		})
	}
}

// An error of the payment system can have the code of a step of another type. A
// handler that reads both types does not pay again after it.
func TestAReleaseThatReadsBothTypesChargesOnce(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	action := urdr.NewAction(app, "billing")
	declined := connect.NewError(connect.CodeFailedPrecondition, "the card was declined")
	p := new(register)
	urdr.On(action, accounts, (*testv1.AccountEvent).GetOpened, "billing/opened", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
		_, err := eitherOf(ctx, a, func() (string, error) { p.charge(a.Effect("charge")); return "", declined })
		return err
	})
	got := urdrtest.React(t, action, accounts, accountEvent("1", opened))
	if n := p.charges.Load(); n != 1 || !errors.Is(got.Err, declined) {
		t.Errorf("the account was charged %d times, and the handler returned %v", n, got.Err)
	}
}

// A release that changes the type itself runs nothing again and loses nothing.
// Its error tells what to do, and a release with the recorded type goes on.
func TestAReleaseThatChangesTheTypeOfAStepWaits(t *testing.T) {
	t.Parallel()
	const receipt, other = `with a result of type "urdrtest.v1.Receipt"`, `with a result of type "urdrtest.v1.Opened"`
	optional := []urdr.ActionOption{urdr.WithOptionalProcessing()}
	for name, tc := range map[string]struct {
		former, wrong, mended stepRelease
		recorded, read        string
		group                 []urdr.GroupOption
		opts                  []urdr.ActionOption
		answer                func(error) error
		// wrongOpts are of the wrong release only, whose errors have named.
		wrongOpts []urdr.ActionOption
		named     string
	}{
		"another type": {former: byReceipt, wrong: byOpened, recorded: receipt, read: other},
		"a new name":   {former: byReceipt, wrong: byRenamed, recorded: receipt, read: other, wrongOpts: []urdr.ActionOption{urdr.WithStoredEffect("payment", "charge")}, named: "payment (stored as charge)"},
		"no result":    {former: byReceipt, wrong: byStep, recorded: receipt, read: "without a result"},
		"a result":     {former: byStep, wrong: byReceipt, recorded: "without a result", read: receipt},
		// The mended release still finds the event that the wrong one began.
		"both types":             {former: byOpened, wrong: byReceipt, mended: byEither, recorded: other, read: receipt},
		"an ignored error":       {former: byReceipt, wrong: byOpened, recorded: receipt, read: other, answer: func(error) error { return nil }},
		"an optional handler":    {former: byReceipt, wrong: byOpened, recorded: receipt, read: other, opts: optional, answer: urdr.Skip},
		"giving up after":        {former: byReceipt, wrong: byOpened, recorded: receipt, read: other, opts: optional, group: []urdr.GroupOption{urdr.WithGiveUpAfter(time.Millisecond)}},
		"giving up, hidden":      {former: byReceipt, wrong: byOpened, recorded: receipt, read: other, opts: optional, group: []urdr.GroupOption{urdr.WithGiveUpAfter(time.Millisecond)}, answer: func(err error) error { return errors.New("billing: " + err.Error()) }},
		"a bound of the retries": {former: byReceipt, wrong: byOpened, recorded: receipt, read: other, group: []urdr.GroupOption{urdr.WithMaxRetries(1)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			p := new(register)
			charged := make(chan error, 1)
			billing(f, tc.former, p, func(ctx context.Context, _ string, err error) error {
				charged <- err
				<-ctx.Done()
				return ctx.Err()
			}, slices.Clone(tc.group), tc.opts...)
			f.migrate(t)
			opened, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
			if err != nil {
				t.Fatal(err)
			}
			stop := run(t, f.app)
			if err := answer(ctx, charged); err != nil {
				t.Fatal(err)
			}
			stop()

			g := newFixtureFor(f.db, f.another)
			var failures atomic.Int32
			wrong := billing(g, tc.wrong, p, func(_ context.Context, _ string, err error) error {
				if err == nil {
					t.Error("the release read a result of another type")
				}
				failures.Add(1)
				if tc.answer != nil {
					return tc.answer(err)
				}
				return err
			}, slices.Clone(tc.group), append(slices.Clone(tc.opts), tc.wrongOpts...)...)
			g.migrate(t)
			stop = run(t, g.app)
			eventually(t, "the event fails again and again", func() bool { return failures.Load() > 4 })
			page, _, err := ops.ListParked(ctx, wrong, "", 10)
			if err != nil || len(page) != 1 || page[0].Failures == 0 {
				t.Fatalf("the event does not wait: %+v, %v", page, err)
			}
			for _, part := range []string{`the step "charge"`, tc.recorded, tc.read, tc.named, "convert"} {
				if !strings.Contains(page[0].Error, part) {
					t.Errorf("the error %q lacks %q", page[0].Error, part)
				}
			}
			stop()

			h := newFixtureFor(f.db, f.another)
			release := tc.mended
			if release == nil {
				release = tc.former
			}
			var runs atomic.Int32
			mended := billing(h, release, p, func(_ context.Context, id string, err error) error {
				if want := tc.recorded != "without a result"; want != (id == "receipt") {
					t.Errorf("the mended release goes on with %q, %v", id, err)
				}
				// The time before does not count for a failure of the event itself.
				if len(tc.group) > 0 && runs.Add(1) == 1 {
					return errNotYet
				}
				return err
			}, slices.Clone(tc.group), tc.opts...)
			h.migrate(t)
			run(t, h.app)
			if err := mended.Await(ctx, opened.Token); err != nil {
				t.Fatal(err, mended.Err())
			}
			if len(tc.group) > 0 && runs.Load() < 2 {
				t.Errorf("the event was given up after %d runs of the mended release", runs.Load())
			}
			if n := p.charges.Load(); n != 1 {
				t.Errorf("the account was charged %d times", n)
			}
		})
	}
}
