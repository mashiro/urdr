package urdr_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

var errLostSkip = errors.New("lost operator reply")

type interruptedSkip struct {
	recovery.SkipDirectory
	lose atomic.Bool
}

func (d *interruptedSkip) FinishActionSkip(ctx context.Context, id string, s recovery.ActionSkip) error {
	if d.lose.Swap(false) {
		return errLostSkip
	}
	return d.SkipDirectory.FinishActionSkip(ctx, id, s)
}

// staleSkip simulates a contract change after the caller checked the owner
// and before the Cell commits. The event and processing IDs still match.
type staleSkip struct {
	urdr.Cell
	stale atomic.Bool
}

func (s *staleSkip) ApplyState(ctx context.Context, req *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	for _, change := range req.GetChanges() {
		if strings.HasPrefix(change.GetKey(), "action-skip/") && s.stale.Load() {
			var data map[string]json.RawMessage
			if err := json.Unmarshal(change.GetValue(), &data); err != nil {
				return nil, err
			}
			if id, ok := data["Contract"]; ok {
				change.SetValue(bytes.Replace(change.GetValue(), id, []byte(`"previous"`), 1))
			}
		}
	}
	return s.Cell.ApplyState(ctx, req)
}

func TestActionChecksLedgerAtStartup(t *testing.T) {
	ctx := t.Context()
	c := urdrtest.NewCluster()
	f := newFixtureFor(nil, func() urdr.Cell { return c })
	a := urdr.NewAction(f.app, "notices")
	dir := &interruptedSkip{SkipDirectory: recovery.SkipDirectory(t.TempDir())}
	if err := ops.RecordSkips(ctx, a, dir); err != nil {
		t.Fatal(err)
	}
	urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, "mail", func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithOptionalProcessing())
	dir.SkipDirectory = recovery.SkipDirectory(t.TempDir())
	wantCode(t, f.app.Migrate(ctx), connect.CodeFailedPrecondition)
}

func TestStandbyCannotSkip(t *testing.T) {
	overBoth(t, func(t *testing.T, c urdr.Cell) {
		ctx := awaitCtx(t)
		gate := &staleSkip{Cell: c}
		owner := func(dir recovery.SkipDirectory) (*fixture, *urdr.Action) {
			f := newFixtureFor(nil, func() urdr.Cell { return gate })
			a := urdr.NewAction(f.app, "notices", urdr.WithMaxRetries(0))
			if err := ops.RecordSkips(ctx, a, dir); err != nil {
				t.Fatal(err)
			}
			urdr.On(a, f.accounts, (*testv1.AccountEvent).GetDeposited, "mail", func(context.Context, urdr.ActionContext, *testv1.Deposited) error {
				return errors.New("unavailable")
			}, urdr.WithOptionalProcessing())
			return f, a
		}
		f, a := owner(recovery.SkipDirectory(t.TempDir()))
		f.migrate(t)
		out, err := f.deposit.Execute(ctx, depositReq("x", 1))
		if err != nil {
			t.Fatal(err)
		}
		pos := endOf(t, out.Token)
		run(t, f.app)
		eventually(t, "failed event", func() bool {
			reply, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "notices"}.Build())
			return err == nil && reply.GetFailure().GetPosition() == pos
		})
		other := recovery.SkipDirectory(t.TempDir())
		next, standby := owner(other)
		run(t, next.app)
		eventually(t, "standby", func() bool { return connect.CodeOf(standby.Err()) == connect.CodeFailedPrecondition })
		wantCode(t, ops.SkipFailed(ctx, standby, pos), connect.CodeFailedPrecondition)
		gate.stale.Store(true)
		wantCode(t, ops.SkipFailed(ctx, a, pos), connect.CodeFailedPrecondition)
		gate.stale.Store(false)
		if err := ops.SkipFailed(ctx, a, pos); err != nil {
			t.Fatal(err)
		}
		if err := a.Await(ctx, out.Token); err != nil {
			t.Fatal(err)
		}
		// A repeat after the worker has passed must not confirm on another ledger.
		wantCode(t, ops.SkipFailed(ctx, standby, pos), connect.CodeFailedPrecondition)
		if err := other.VisitActionSkips(ctx, skipLedgerID(t, other), func(recovery.ActionSkip, bool) error {
			return errors.New("standby wrote a skip")
		}); err != nil {
			t.Fatal(err)
		}
	})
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
			var opts []urdr.GroupOption
			if auto {
				opts = []urdr.GroupOption{urdr.WithGiveUpAfter(time.Millisecond), urdr.WithMaxBackoff(10 * time.Millisecond)}
			} else {
				opts = []urdr.GroupOption{urdr.WithMaxRetries(0)}
			}
			a := urdr.NewAction(f.app, "notices", opts...)
			if err := ops.RecordSkips(t.Context(), a, ledger); err != nil {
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
				if err := ops.SkipFailed(ctx, a, pos); !errors.Is(err, errLostSkip) {
					t.Fatal(err)
				}
				if err := ops.SkipFailed(ctx, a, pos); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Await(ctx, out.Token); err != nil {
				t.Fatal(err)
			}
			stop()
			var saved recovery.ActionSkip
			if err := ledger.VisitActionSkips(ctx, skipLedgerID(t, ledger), func(s recovery.ActionSkip, done bool) error {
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
			if err := ops.RecordSkips(t.Context(), moved, ledger); err != nil {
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
			if err := ops.Resume(ctx, moved); err != nil {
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
	if err := ledger.PrepareActionSkip(ctx, skipLedgerID(t, ledger), s); err != nil {
		t.Fatal(err)
	}
	after := restart(nil)
	for _, id := range []string{"sms", "mail"} {
		next := newFixtureFor(nil, func() urdr.Cell { return after })
		a := urdr.NewAction(next.app, id)
		if err := ops.RecordSkips(t.Context(), a, ledger); err != nil {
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
		if err := ops.RecordSkips(t.Context(), a, recovery.SkipDirectory(dir)); err != nil {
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

func skipLedgerID(t *testing.T, ledger recovery.ActionSkipLedger) string {
	t.Helper()
	id, err := ledger.Identity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// overBoth runs a test on a Cell in the process and on one behind HTTP.
func overBoth(t *testing.T, test func(t *testing.T, cell urdr.Cell)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			cell := open()
			if err := cell.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(cell))
				t.Cleanup(srv.Close)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				cell = remote
			}
			test(t, cell)
		})
	}
}
