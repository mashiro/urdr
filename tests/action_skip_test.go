package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

type interruptedSkip struct {
	recovery.SkipDirectory
	lose atomic.Bool
}

func (d *interruptedSkip) FinishActionSkip(ctx context.Context, s recovery.ActionSkip) error {
	if d.lose.Swap(false) {
		return errLostSkip
	}
	return d.SkipDirectory.FinishActionSkip(ctx, s)
}

func TestDurableActionSkip(t *testing.T) {
	for _, auto := range []bool{false, true} {
		t.Run(map[bool]string{false: "operator", true: "automatic"}[auto], func(t *testing.T) {
			ctx := awaitCtx(t)
			c := urdrtest.NewCluster()
			ledger := &interruptedSkip{SkipDirectory: recovery.SkipDirectory(t.TempDir())}
			f := newFixtureFor(nil, func() urdr.Cell { return c })
			f.migrate(t)
			out, err := f.deposit.Execute(ctx, depositReq("x", 1))
			if err != nil {
				t.Fatal(err)
			}
			pos := endOf(t, out.Token)
			// The backup predates the first owner and its skip.
			backup := c.Backup()
			f = newFixtureFor(nil, func() urdr.Cell { return c })
			var opts []urdr.ReactorOption
			if auto {
				opts = []urdr.ReactorOption{urdr.WithGiveUpAfter(time.Millisecond), urdr.WithMaxBackoff(10 * time.Millisecond)}
			} else {
				opts = []urdr.ReactorOption{urdr.WithMaxRetries(0)}
			}
			a := urdr.NewAction(f.app, "notices", opts...)
			if err := a.RecordSkips(t.Context(), ledger); err != nil {
				t.Fatal(err)
			}
			urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, "mail", func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return errors.New("unavailable") }, urdr.WithOptionalProcessing())
			f.migrate(t)
			stop := run(t, f.app)
			if !auto {
				eventually(t, "failure", func() bool {
					f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "notices"}.Build())
					return err == nil && f.GetFailure().GetPosition() == pos
				})
				_, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "notices", Position: pos}.Build())
				wantCode(t, err, connect.CodeFailedPrecondition)
				ledger.lose.Store(true)
				if err := a.SkipFailed(ctx, pos); !errors.Is(err, errLostSkip) {
					t.Fatal(err)
				}
				if err := a.SkipFailed(ctx, pos); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Await(ctx, out.Token); err != nil {
				t.Fatal(err)
			}
			stop()
			var saved recovery.ActionSkip
			if err := ledger.VisitActionSkips(ctx, func(s recovery.ActionSkip, done bool) error {
				if !done || s.Position != pos || len(s.Processing) != 1 || s.Processing[0] != "mail" {
					t.Fatal(s, done)
				}
				saved = s
				return nil
			}); err != nil || saved.Operation == "" {
				t.Fatal(err, saved)
			}
			restored := backup()
			resumeTestBackup(t, restored.Recovery(recovery.EpochDirectory(t.TempDir())), nil)
			after, err := restored.Reopen()
			if err != nil {
				t.Fatal(err)
			}
			next := newFixtureFor(nil, func() urdr.Cell { return after })
			moved := urdr.NewAction(next.app, "new-notices", urdr.WithStart(urdr.FromBeginning()))
			if err := moved.RecordSkips(t.Context(), ledger); err != nil {
				t.Fatal(err)
			}
			var n atomic.Int32
			for _, id := range []string{"mail", "sms"} {
				urdr.On(moved, next.accounts, (*testv1.AccountEvent).GetDeposited, id, func(context.Context, urdr.ActionContext, *testv1.Deposited) error {
					if id == "mail" {
						n.Add(10)
					} else {
						n.Add(1)
					}
					return nil
				}, urdr.WithOptionalProcessing())
			}
			next.migrate(t)
			if err := moved.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			urdrtest.Run(t, next.app)
			urdrtest.Settle(t, next.app)
			if n.Load() != 1 {
				t.Fatalf("restored handlers %d, want sms only", n.Load())
			}
		})
	}
}

func TestAnUnconfirmedSkipStopsOnlyItsOwnerAfterRestore(t *testing.T) {
	ctx := t.Context()
	_, c, restart := openTestCell(t, 4, 0, 0)
	f := newFixtureFor(nil, func() urdr.Cell { return c })
	f.migrate(t)
	out, err := f.deposit.Execute(ctx, depositReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	ledger := recovery.SkipDirectory(t.TempDir())
	s := recovery.ActionSkip{Source: c.PositionInfo().GetSource(), Epoch: c.Epoch(), Operation: "operator", Group: "notices", Position: endOf(t, out.Token), Processing: []string{"mail"}}
	if err := ledger.PrepareActionSkip(ctx, s); err != nil {
		t.Fatal(err)
	}
	after := restart(nil)
	for _, id := range []string{"sms", "mail"} {
		next := newFixtureFor(nil, func() urdr.Cell { return after })
		a := urdr.NewAction(next.app, id)
		if err := a.RecordSkips(t.Context(), ledger); err != nil {
			t.Fatal(err)
		}
		urdr.On(a, next.accounts, (*testv1.AccountEvent).GetDeposited, id, func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithOptionalProcessing())
		err := next.app.Migrate(ctx)
		if id == "mail" && err == nil || id == "sms" && err != nil {
			t.Fatal(id, err)
		}
	}
}

func TestAnotherSkipLedgerIsRefusedAfterARestore(t *testing.T) {
	_, c, restart := openTestCell(t, 4, 0, 0)
	path := t.TempDir()
	migrate := func(c urdr.Cell, dir string) error {
		f := newFixtureFor(nil, func() urdr.Cell { return c })
		a := urdr.NewAction(f.app, "notices")
		if err := a.RecordSkips(t.Context(), recovery.SkipDirectory(dir)); err != nil {
			t.Fatal(err)
		}
		urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, "mail", func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithOptionalProcessing())
		return f.app.Migrate(t.Context())
	}
	if err := migrate(c, path); err != nil {
		t.Fatal(err)
	}
	after := restart(nil)
	wantCode(t, migrate(after, t.TempDir()), connect.CodeFailedPrecondition)
	if err := migrate(after, path); err != nil {
		t.Fatal(err)
	}
}
