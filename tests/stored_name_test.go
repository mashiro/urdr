package urdr_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// namedRelease is a release whose code has its own names for the same handlers
// and effects.
type namedRelease struct {
	prefix string
	// stored tells it the names that the first release stored.
	stored bool
	// newEffects leaves out WithStoredEffect.
	newEffects bool
}

// shown is the name that an operator sees besides the stored one.
func (n namedRelease) shown(stored string) string {
	if n.prefix == "" {
		return ""
	}
	return n.prefix + stored
}

var namedEffects = []string{"charge", "receipt", "copy", "share", "pay", "notice"}

// did is what the runs of a handler did, in all releases.
type did struct {
	mu   sync.Mutex
	what []string
}

func (d *did) add(s string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.what = append(d.what, s)
}

func (d *did) sorted() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Sorted(slices.Values(d.what))
}

// register makes a handler with every kind of name, for the accounts whose name
// starts with "source". It returns what end returns.
func (n namedRelease) register(f *fixture, commands urdrv1connect.CommandServiceClient, d *did, end func(context.Context) error) *urdr.Action {
	action := urdr.NewAction(f.app, "payments")
	bank := remoteTo(f.app, "bank", commands)
	name := func(s string) string { return n.prefix + s }
	var opts, cancel []urdr.ActionOption
	if n.stored {
		opts = append(opts, urdr.WithStoredName("pay"))
		cancel = append(cancel, urdr.WithStoredName("cancel"))
		for _, e := range namedEffects {
			if n.newEffects {
				break
			}
			opts = append(opts, urdr.WithStoredEffect(name(e), e))
		}
	}
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, name("pay"), func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		if !strings.HasPrefix(a.ID, "source") {
			return nil
		}
		if err := urdr.Step(ctx, a, name("charge"), func(context.Context) error { d.add("charge " + a.ID); return nil }); err != nil {
			return err
		}
		receipt, err := urdr.StepResult(ctx, a, name("receipt"), func(context.Context) (*testv1.Receipt, error) {
			d.add("receipt " + a.ID)
			return testv1.Receipt_builder{Id: "of " + n.prefix}.Build(), nil
		}, urdr.WithStepItem(""))
		if err != nil {
			return err
		}
		if _, _, err := f.deposit.Send(ctx, a, name("copy"), depositReq("copy", 1)); err != nil {
			return err
		}
		for _, item := range []string{"", "one"} {
			if _, _, err := f.deposit.SendItem(ctx, a, name("share"), item, depositReq("share", 1)); err != nil {
				return err
			}
		}
		if err := f.deposit.Schedule(ctx, a, "bonus/"+a.ID, time.Now().Add(time.Hour), depositReq("bonus", 1)); err != nil {
			return err
		}
		if _, err := bank.Send(ctx, a, name("pay"), depositReq("target", 1)); err != nil {
			return err
		}
		d.add("done " + a.ID + " with receipt " + receipt.GetId() + " and " + a.Effect(name("notice")) + a.ItemEffect(name("notice"), "x"))
		return end(ctx)
	}, opts...)
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetWithdrawn, name("cancel"), func(ctx context.Context, a urdr.ActionContext, _ *testv1.Withdrawn) error {
		return f.deposit.Cancel(ctx, a, "bonus/"+a.ID)
	}, append(cancel, urdr.WithTimersOf(name("pay")))...)
	return action
}

var (
	firstNames  = namedRelease{}
	secondNames = namedRelease{prefix: "second-", stored: true}
	thirdNames  = namedRelease{prefix: "third-", stored: true}
)

// TestARenamedHandlerKeepsItsWork stops a release at the end of its handler. The
// next one has other names in its code. Nothing happens twice, the event does
// not wait, and a timer still belongs to the handler.
func TestARenamedHandlerKeepsItsWork(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		former, next namedRelease
		// lost loses the answer about the last send of the former release.
		lost bool
	}{
		"renamed":                  {firstNames, secondNames, false},
		"renamed during a send":    {firstNames, secondNames, true},
		"going back":               {secondNames, firstNames, false},
		"going back during a send": {secondNames, firstNames, true},
		"renamed again":            {secondNames, thirdNames, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			src, dst := newFixture(t), newFixture(t)
			dst.migrate(t)
			direct := depositEndpoint(t, dst)
			former := newFixtureFor(src.db, src.another)
			begun, all := make(chan struct{}, 1), new(did)
			bank := direct
			reached := func() {
				select {
				case begun <- struct{}{}:
				default:
				}
			}
			if c.lost {
				bank = &loseAll{CommandServiceClient: signalled{direct, reached}, arrives: true}
			}
			c.former.register(former, bank, all, func(ctx context.Context) error {
				reached()
				<-ctx.Done()
				return ctx.Err()
			})
			former.migrate(t)
			out, err := former.deposit.Execute(ctx, depositReq("source", 7))
			if err != nil {
				t.Fatal(err)
			}
			stop := run(t, former.app)
			select {
			case <-begun:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()

			next := newFixtureFor(src.db, src.another)
			action := c.next.register(next, direct, all, func(context.Context) error { return nil })
			next.migrate(t)
			if c.lost {
				open := onlyPendingSend(t, next.app)
				if open.GetProcessingId() != "pay" || open.GetName() != "pay" {
					t.Errorf("the open send is stored as %q of %q", open.GetName(), open.GetProcessingId())
				}
				if want := c.next.shown("pay"); open.GetHandlerName() != want || open.GetEffectName() != want {
					t.Errorf("the open send is of %q and %q, want %q", open.GetHandlerName(), open.GetEffectName(), want)
				}
			}
			urdrtest.Run(t, next.app)
			short, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			if err := action.Await(short, out.Token); err != nil {
				t.Fatalf("the event waits: %v", connect.CodeOf(err))
			}
			for id, want := range map[string]int64{"copy": 1, "share": 2} {
				if got := next.balance(t, id); got != want {
					t.Errorf("%s has %d, want %d", id, got, want)
				}
			}
			if got := accountBalance(t, dst.cell, "target"); got != 1 {
				t.Errorf("the bank has %d, want 1", got)
			}
			got := all.sorted()
			if got = slices.Compact(got); len(got) != 3 {
				t.Errorf("the handlers did %q, want one charge, one receipt and the same keys", got)
			}
			for _, by := range []string{"", "pay", c.next.prefix + "pay"} {
				if n := scheduledOf(t, next.app, by); len(n) != 1 || n[0].GetProcessingId() != "pay" || n[0].GetHandlerName() != c.next.shown("pay") {
					t.Errorf("the scheduled commands of %q = %v, want one of the handler", by, n)
				}
			}
			withdrawn, err := next.withdraw.Execute(ctx, withdrawReq("source", 1))
			if err != nil {
				t.Fatal(err)
			}
			if err := action.Await(ctx, withdrawn.Token); err != nil {
				t.Fatal(err)
			}
			if n := scheduledOf(t, next.app, ""); len(n) != 0 {
				t.Errorf("the scheduled commands = %v, want the timer canceled", n)
			}
		})
	}
}

// TestARenameWithoutItsStoredName shows what the options are for.
func TestARenameWithoutItsStoredName(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	direct, all := depositEndpoint(t, dst), new(did)
	ended := make(chan struct{}, 1)
	firstNames.register(src, direct, all, func(ctx context.Context) error {
		ended <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	src.migrate(t)
	out, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, src.app)
	<-ended
	stop()
	other := newFixtureFor(src.db, src.another)
	namedRelease{prefix: "second-"}.register(other, direct, all, func(context.Context) error { return nil })
	if err := other.app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a handler with another stored name: %v", err)
	}
	next := newFixtureFor(src.db, src.another)
	action := namedRelease{prefix: "second-", stored: true, newEffects: true}.register(next, direct, all, func(context.Context) error { return nil })
	next.migrate(t)
	urdrtest.Run(t, next.app)
	if err := action.Await(ctx, out.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if got := next.balance(t, "copy"); got != 2 {
		t.Errorf("the copy has %d, want 2: an effect with another stored name is another one", got)
	}
}

// TestReleasesWithOtherNamesWorkTogether runs both releases at once.
func TestReleasesWithOtherNamesWorkTogether(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	direct, all := depositEndpoint(t, dst), new(did)
	var actions []*urdr.Action
	var apps []*urdr.App
	const events = 12
	for i, n := range []namedRelease{firstNames, secondNames, thirdNames} {
		f := newFixtureFor(src.db, src.another)
		actions = append(actions, n.register(f, direct, all, func(context.Context) error { return nil }))
		f.migrate(t)
		if i == 0 {
			for e := range events {
				if _, err := f.deposit.Execute(ctx, depositReq("source"+strconv.Itoa(e), 1)); err != nil {
					t.Fatal(err)
				}
			}
		}
		urdrtest.Run(t, f.app)
		apps = append(apps, f.app)
	}
	last, err := src.deposit.Execute(ctx, depositReq("source", 1))
	if err != nil {
		t.Fatal(err)
	}
	for i, a := range actions {
		if err := a.Await(ctx, last.Token); err != nil {
			t.Fatal(err, a.Err())
		}
		urdrtest.Settle(t, apps[i])
	}
	if got := accountBalance(t, dst.cell, "target"); got != events+1 {
		t.Errorf("the bank has %d, want %d", got, events+1)
	}
	if got := src.balance(t, "share"); got != 2*(events+1) {
		t.Errorf("share has %d, want %d", got, 2*(events+1))
	}
}

// signalled tells when a command arrived.
type signalled struct {
	urdrv1connect.CommandServiceClient
	reached func()
}

func (s signalled) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	defer s.reached()
	return s.CommandServiceClient.ExecuteCommand(ctx, r)
}

func scheduledOf(t *testing.T, app *urdr.App, handler string) []*v.ScheduledCommand {
	t.Helper()
	out, err := operatorClient(t, app).ListScheduledCommands(t.Context(), v.ListScheduledCommandsRequest_builder{ProcessingId: handler}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return out.GetCommands()
}
