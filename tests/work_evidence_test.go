package urdr_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

type unavailableWork struct {
	recovery.WorkDirectory
	at string
}

var errNoWorkLedger = errors.New("work ledger unavailable")

func (d unavailableWork) RecordWork(ctx context.Context, w recovery.ActionWork) error {
	if d.at == "choice" && w.Step != nil || d.at == "attempt" && w.Effect != nil && !w.Effect.HasDecision() || d.at == "decision" && w.Effect.HasDecision() {
		return errNoWorkLedger
	}
	return d.WorkDirectory.RecordWork(ctx, w)
}

func TestEvidenceBeforeUsingActionWork(t *testing.T) {
	for _, at := range []string{"choice", "attempt", "decision", "success"} {
		t.Run(at, func(t *testing.T) {
			ctx := awaitCtx(t)
			src, dst := newFixture(t), newFixture(t)
			dst.migrate(t)
			calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
			calls.calls.Store(1)
			ledger := unavailableWork{recovery.WorkDirectory(t.TempDir()), at}
			a, bank := urdr.NewAction(src.app, "payments"), trackedDeposit(src.app, calls)
			if err := ops.RecordWork(ctx, a, ledger); err != nil {
				t.Fatal(err)
			}
			var chose atomic.Bool
			result := make(chan error, 1)
			urdr.On(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				target, err := urdr.StepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) { return depositReq("target", e.GetAmount()), nil })
				if err == nil {
					chose.Store(true)
					_, err = bank.Send(ctx, a, "credit", target)
				}
				result <- err
				<-ctx.Done()
				return ctx.Err()
			})
			src.migrate(t)
			if _, err := src.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
				t.Fatal(err)
			}
			stop := run(t, src.app)
			select {
			case err := <-result:
				stop()
				if at == "success" && err != nil || at != "success" && !errors.Is(err, errNoWorkLedger) {
					t.Errorf("result at %s: %v", at, err)
				}
			case <-ctx.Done():
				stop()
				t.Fatal(ctx.Err())
			}
			if chose.Load() != (at != "choice") || (calls.calls.Load() > 1) != (at == "success" || at == "decision") {
				t.Errorf("used unrecorded work at %s: chose %v, calls %d", at, chose.Load(), calls.calls.Load()-1)
			}
			var steps, attempts, decisions int
			err := ledger.VisitWork(ctx, func(w recovery.ActionWork) error {
				if w.Subscriber != "payments" || w.Contract == "" || w.Source != src.cell.PositionInfo().GetSource() {
					t.Errorf("work without provenance: %v", w)
				}
				if w.Step != nil {
					steps++
				} else if w.Effect.HasDecision() {
					decisions++
				} else if w.Effect.GetAttempt() == 1 {
					attempts++
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if (steps == 1) != (at != "choice") || (attempts == 1) != (at == "decision" || at == "success") || (decisions == 1) != (at == "success") {
				t.Errorf("evidence at %s: %d %d %d", at, steps, attempts, decisions)
			}
		})
	}
}

// A backup taken before the choice has neither Step nor effect. The
// destination and the evidence survive the loss of both records.
func TestRestoreActionWork(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(map[bool]string{true: "split", false: "same"}[moved], func(t *testing.T) { restoreActionWork(t, moved) })
	}
}
func restoreActionWork(t *testing.T, moved bool) {
	ctx := awaitCtx(t)
	cell := urdrtest.NewCluster()
	dst := newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	calls.calls.Store(1)
	ledger := recovery.WorkDirectory(t.TempDir())
	answers := make(chan error, 2)
	var choices atomic.Int32
	owner := func(c urdr.Cell, split bool) (*fixture, *urdr.Action) {
		src := newFixtureFor(nil, func() urdr.Cell { return c })
		name := "payments"
		if split {
			name = "credits"
		}
		a, bank := urdr.NewAction(src.app, name), trackedDeposit(src.app, calls)
		if err := ops.RecordWork(ctx, a, ledger); err != nil {
			t.Fatal(err)
		}
		urdr.On(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
			target, err := urdr.StepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) {
				if choices.Add(1) != 1 {
					return depositReq("other", e.GetAmount()), nil
				}
				return depositReq("target", e.GetAmount()), nil
			})
			if err == nil {
				_, err = bank.Send(ctx, a, "credit", target)
			}
			answers <- err
			return err
		})
		if moved {
			old := a
			if split {
				old = urdr.NewAction(src.app, "payments")
				if err := ops.RecordWork(ctx, old, ledger); err != nil {
					t.Fatal(err)
				}
			}
			urdr.On(old, src.accounts, (*testv1.AccountEvent).GetMoneyIn, "notes", func(context.Context, urdr.ActionContext, *testv1.MoneyIn) error { return nil })
			if split {
				changeEmission(t, src.app, "split", ops.WithSplit(old, a))
			}
		}
		src.migrate(t)
		return src, a
	}
	before, _ := owner(cell, false)
	if _, err := before.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
		t.Fatal(err)
	}
	backup := cell.Backup()
	if moved {
		before, _ = owner(cell, true)
	}
	stop := run(t, before.app)
	if err := answer(ctx, answers); err != nil {
		stop()
		t.Fatal(err)
	}
	urdrtest.Settle(t, before.app)
	stop()
	restored := backup()
	s := restored.Recovery(recovery.EpochDirectory(t.TempDir()))
	defer func() { _ = s.Close() }()
	epoch := recovery.NewEpoch()
	if err := s.Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	approve := func() error {
		report, err := s.Inspect(ctx)
		if err != nil {
			return err
		}
		a := recovery.Approval{Epoch: epoch, Operator: "test", Digest: report.Digest(), Evidence: map[recovery.Question]string{}}
		for _, q := range report.Questions {
			a.Evidence[q] = "checked"
		}
		return s.Resume(ctx, a)
	}
	if err := approve(); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("before review: %v", err)
	}
	for range 2 {
		if err := recovery.RestoreWork(ctx, s, epoch, "payments-1", ledger); err != nil {
			t.Fatal(err)
		}
	}
	if err := recovery.RestoreWork(ctx, s, epoch, "different", ledger); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("changed operation: %v", err)
	}
	if err := approve(); err != nil {
		t.Fatal(err)
	}
	current, err := restored.Reopen()
	if err != nil {
		t.Fatal(err)
	}
	after, a := owner(current, false)
	if err := ops.Resume(ctx, a); err != nil {
		t.Fatal(err)
	}
	stop = run(t, after.app)
	defer stop()
	if err := answer(ctx, answers); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, after.app)
	if choices.Load() != 1 || calls.calls.Load() != 2 || calls.lookups.Load() != 0 || accountBalance(t, dst.cell, "target") != 7 {
		t.Errorf("choices %d sends %d lookups %d", choices.Load(), calls.calls.Load()-1, calls.lookups.Load())
	}
}

// movedAttempt has a decision that the next owner copied first.
type movedAttempt struct{ recovery.WorkLedger }

func (m movedAttempt) VisitWork(ctx context.Context, visit func(recovery.ActionWork) error) error {
	return m.WorkLedger.VisitWork(ctx, func(w recovery.ActionWork) error {
		if !w.Effect.HasDecision() {
			w.Subscriber = "former"
		}
		return visit(w)
	})
}

// The destination decided the command but its reply never reached the
// sender. The backup still has the pending marker and no decision.
func TestConfirmActionWork(t *testing.T) {
	ctx := awaitCtx(t)
	_, cell, restart := openRecoveryCell(t, 4, 0, 0)
	dst := newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	ledger := recovery.WorkDirectory(t.TempDir())
	failed := make(chan error, 1)
	src := newFixtureFor(nil, func() urdr.Cell { return cell })
	action, remote := urdr.NewAction(src.app, "payments"), trackedDeposit(src.app, calls)
	if err := ops.RecordWork(ctx, action, ledger); err != nil {
		t.Fatal(err)
	}
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		_, err := remote.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
		failed <- err
		<-ctx.Done()
		return ctx.Err()
	})
	src.migrate(t)
	if _, err := src.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, src.app)
	err := answer(ctx, failed)
	stop()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("missing lost reply: %v", err)
	}
	current := restart(func(s recovery.Storage) {
		epoch := recovery.NewEpoch()
		if err := s.Isolate(ctx, epoch); err != nil {
			t.Fatal(err)
		}
		restore := func() error { return recovery.RestoreWork(ctx, s, epoch, "payments-2", ledger) }
		if err := restore(); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("unknown outcome: %v", err)
		}
		var attempt recovery.ActionWork
		if err := ledger.VisitWork(ctx, func(w recovery.ActionWork) error { attempt = w; return nil }); err != nil {
			t.Fatal(err)
		}
		if attempt.Effect.GetAttempt() != 1 || attempt.Effect.HasDecision() {
			t.Fatal("missing first attempt")
		}
		// An attempt on either side of a gap does not establish a history.
		partial := recovery.WorkDirectory(t.TempDir())
		id, err := partial.Identity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range []uint64{1, 3} {
			row := attempt
			row.Ledger = id
			row.Effect = proto.CloneOf(attempt.Effect)
			row.Effect.SetAttempt(n)
			if err := partial.RecordWork(ctx, row); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := ops.ConfirmWork(ctx, remote, partial, attempt.Source, attempt.Key); connect.CodeOf(err) != connect.CodeDataLoss || calls.lookups.Load() != 0 {
			t.Fatalf("gap in attempt history: %v, %d lookups", err, calls.lookups.Load())
		}
		if _, err := ops.ConfirmWork(ctx, remote, ledger, attempt.Source, attempt.Key); err != nil {
			t.Fatal(err)
		}
		if w, err := recovery.FindWork(ctx, movedAttempt{ledger}, attempt.Source, attempt.Key); err != nil || w.Subscriber != "former" || !w.Effect.HasDecision() {
			t.Fatalf("the decision left the owner of its attempt: %q, %v", w.Subscriber, err)
		}
		if err := restore(); err != nil {
			t.Fatal(err)
		}
		report, err := s.Inspect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a := recovery.Approval{Epoch: epoch, Operator: "test", Digest: report.Digest(), Evidence: map[recovery.Question]string{}}
		for _, q := range report.Questions {
			a.Evidence[q] = "checked"
		}
		if err := s.Resume(ctx, a); err != nil {
			t.Fatal(err)
		}
	})
	defer func() { _ = current.Close() }()
	if calls.calls.Load() != 1 || calls.lookups.Load() != 1 || accountBalance(t, dst.cell, "target") != 7 {
		t.Fatalf("sent %d looked up %d", calls.calls.Load(), calls.lookups.Load())
	}
}

// decisionOutage fails the copy of a decision while it is down.
type decisionOutage struct {
	recovery.WorkDirectory
	down *atomic.Bool
}

func (d decisionOutage) RecordWork(ctx context.Context, w recovery.ActionWork) error {
	if d.down.Load() && w.Effect.HasDecision() {
		return errNoWorkLedger
	}
	return d.WorkDirectory.RecordWork(ctx, w)
}

// A backup can lack an event or an Action that the ledger knows, and a later
// owner can be the first to copy a decision. None of that may close the Cell
// for good, and no command may be sent again.
func TestRestoreWorkWithGaps(t *testing.T) {
	for name, tc := range map[string]struct {
		// What happens after the backup.
		loseReply, event, action, release bool
		gap                               recovery.WorkGap
		target                            int64
	}{
		"lost event":                    {event: true, gap: recovery.WorkEventLost, target: 15},
		"unregistered Action":           {action: true, gap: recovery.WorkUnregistered, target: 14},
		"decision copied by next owner": {release: true, target: 7},
		"attempt open in the backup":    {release: true, loseReply: true, target: 7},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			cell, dst := urdrtest.NewCluster(), newFixture(t)
			dst.migrate(t)
			calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
			if !tc.loseReply {
				calls.calls.Store(1)
			}
			ledger := decisionOutage{recovery.WorkDirectory(t.TempDir()), new(atomic.Bool)}
			answers := make(chan error, 100)
			// release is one version of the application.
			release := func(c urdr.Cell, second, next bool) (*fixture, []*urdr.Action) {
				src := newFixtureFor(nil, func() urdr.Cell { return c })
				bank := trackedDeposit(src.app, calls)
				var actions []*urdr.Action
				add := func(name string) {
					a := urdr.NewAction(src.app, name)
					if err := ops.RecordWork(ctx, a, ledger); err != nil {
						t.Fatal(err)
					}
					urdr.On(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay-"+name, func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
						_, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
						answers <- err
						return err
					})
					actions = append(actions, a)
				}
				add("payments")
				if second {
					add("points")
				}
				if next {
					urdr.On(actions[0], src.accounts, (*testv1.AccountEvent).GetMoneyIn, "notes", func(context.Context, urdr.ActionContext, *testv1.MoneyIn) error { return nil })
					changeEmission(t, src.app, "next", ops.WithReplace(actions[0]))
				}
				src.migrate(t)
				return src, actions
			}
			fail := func(app *urdr.App) {
				t.Helper()
				stop := run(t, app)
				err := answer(ctx, answers)
				stop()
				if err == nil {
					t.Fatal("the send did not fail")
				}
			}
			src, _ := release(cell, false, false)
			deposit(t, src, "source", 7)
			if tc.loseReply {
				fail(src.app)
			}
			backup := cell.Backup()
			if tc.event {
				deposit(t, src, "source", 8)
			}
			if tc.action {
				src, _ = release(cell, true, false)
			}
			if tc.release {
				ledger.down.Store(true)
				src, _ = release(cell, false, false)
				fail(src.app)
				ledger.down.Store(false)
				src, _ = release(cell, false, true)
			}
			stop := run(t, src.app)
			urdrtest.Settle(t, src.app)
			stop()
			sent := calls.calls.Load()

			restored := backup()
			s := restored.Recovery(recovery.EpochDirectory(t.TempDir()))
			defer func() { _ = s.Close() }()
			epoch := recovery.NewEpoch()
			if err := s.Isolate(ctx, epoch); err != nil {
				t.Fatal(err)
			}
			restore := func() error { return recovery.RestoreWork(ctx, s, epoch, "gaps", ledger) }
			if tc.gap != "" {
				if err := restore(); connect.CodeOf(err) != connect.CodeFailedPrecondition {
					t.Fatalf("restored an unexplained gap: %v", err)
				}
				open, err := recovery.ReviewWork(ctx, s, ledger)
				if err != nil || len(open) != 1 || open[0].Gap != tc.gap || !open[0].Work.Effect.HasDecision() {
					t.Fatalf("review %+v, %v, want one entry with %s", open, err, tc.gap)
				}
				if err := recovery.ReconcileWork(ctx, ledger, open[0], "ops", "case 12"); err != nil {
					t.Fatal(err)
				}
			}
			if err := restore(); err != nil {
				t.Fatal(err)
			}
			report, err := s.Inspect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			a := recovery.Approval{Epoch: epoch, Operator: "test", Digest: report.Digest(), Evidence: map[recovery.Question]string{}}
			for _, q := range report.Questions {
				a.Evidence[q] = "checked"
			}
			if err := s.Resume(ctx, a); err != nil {
				t.Fatal(err)
			}
			current, err := restored.Reopen()
			if err != nil {
				t.Fatal(err)
			}
			after, actions := release(current, tc.action, false)
			for _, a := range actions {
				if err := ops.Resume(ctx, a); err != nil {
					t.Fatal(err)
				}
			}
			stop = run(t, after.app)
			defer stop()
			urdrtest.Settle(t, after.app)
			if n, got := calls.calls.Load(), accountBalance(t, dst.cell, "target"); n != sent || got != tc.target {
				t.Errorf("%d sends after the restore, balance %d, want none and %d", n-sent, got, tc.target)
			}
		})
	}
}

// refusedOnce fails the first command before the destination gets it.
type refusedOnce struct {
	urdrv1connect.CommandServiceClient
	calls atomic.Int32
}

func (c *refusedOnce) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if c.calls.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "the destination is down")
	}
	return c.CommandServiceClient.ExecuteCommand(ctx, r)
}

// An Action sends twice before a release records its work. The change waits for
// the outcome. The ledger then gets the decision, and no start that it never saw.
func TestRecordWorkAfterRetries(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	cell, dst := urdrtest.NewCluster(), newFixture(t)
	dst.migrate(t)
	calls := &refusedOnce{CommandServiceClient: depositEndpoint(t, dst)}
	ledger := recovery.WorkDirectory(t.TempDir())
	answers := make(chan error, 10)
	var finish atomic.Bool
	release := func(c urdr.Cell, records bool) (*fixture, *urdr.Action) {
		src := newFixtureFor(nil, func() urdr.Cell { return c })
		a, bank := urdr.NewAction(src.app, "payments"), trackedDeposit(src.app, calls)
		if records {
			if err := ops.RecordWork(ctx, a, ledger); err != nil {
				t.Fatal(err)
			}
		}
		urdr.On(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
			_, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
			answers <- err
			if finish.Load() {
				return err
			}
			// The process ends before it acknowledges the event.
			<-ctx.Done()
			return ctx.Err()
		})
		return src, a
	}
	once := func(app *urdr.App) error {
		t.Helper()
		stop := run(t, app)
		defer stop()
		return answer(ctx, answers)
	}
	old, _ := release(cell, false)
	old.migrate(t)
	deposit(t, old, "source", 7)
	if err := once(old.app); err == nil {
		t.Fatal("the first attempt did not fail")
	}

	next, action := release(cell, true)
	change, err := ops.BeginEmissionChange(ctx, next.app, "early", ops.WithReplace(action))
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := change.Complete(short); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "without a known outcome") {
		t.Fatalf("began to record with an open send: %v", err)
	}
	if err := ops.AbortEmissionChange(ctx, next.app, "early"); err != nil {
		t.Fatal(err)
	}
	old, _ = release(cell, false)
	old.migrate(t)
	if err := once(old.app); err != nil {
		t.Fatal(err)
	}

	older := cell.Backup()
	next, action = release(cell, true)
	changeEmission(t, next.app, "record", ops.WithReplace(action))
	next.migrate(t)
	backup := cell.Backup()
	finish.Store(true)
	stop := run(t, next.app)
	urdrtest.Settle(t, next.app)
	stop()
	var work []recovery.ActionWork
	if err := ledger.VisitWork(ctx, func(w recovery.ActionWork) error { work = append(work, w); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(work) != 1 || !work[0].Effect.HasDecision() || work[0].Effect.GetAttempt() != 2 {
		t.Errorf("the ledger has %+v, want only the decision of the second attempt", work)
	}

	// Nothing in a backup from before the change names the ledger.
	unaware := older().Recovery(recovery.EpochDirectory(t.TempDir()))
	defer func() { _ = unaware.Close() }()
	epoch := recovery.NewEpoch()
	if err := unaware.Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	if err := recovery.RestoreWork(ctx, unaware, epoch, "older", ledger); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a ledger that the backup does not name: %v", err)
	}
	if report, err := unaware.Inspect(ctx); err != nil || len(report.Work) != 0 {
		t.Errorf("report of the older backup: %+v, %v", report, err)
	}

	restored := backup()
	s := restored.Recovery(recovery.EpochDirectory(t.TempDir()))
	defer func() { _ = s.Close() }()
	epoch = recovery.NewEpoch()
	if err := s.Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	if err := recovery.RestoreWork(ctx, s, epoch, "retries", ledger); err != nil {
		t.Fatalf("restore: %v", err)
	}
	report, err := s.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	approval := recovery.Approval{Epoch: epoch, Operator: "test", Digest: report.Digest(), Evidence: map[recovery.Question]string{}}
	for _, q := range report.Questions {
		approval.Evidence[q] = "checked"
	}
	if err := s.Resume(ctx, approval); err != nil {
		t.Fatal(err)
	}
	current, err := restored.Reopen()
	if err != nil {
		t.Fatal(err)
	}
	after, action := release(current, true)
	after.migrate(t)
	if err := ops.Resume(ctx, action); err != nil {
		t.Fatal(err)
	}
	stop = run(t, after.app)
	defer stop()
	urdrtest.Settle(t, after.app)
	if n, got := calls.calls.Load(), accountBalance(t, dst.cell, "target"); n != 2 || got != 7 {
		t.Errorf("%d sends, balance %d, want 2 and 7", n, got)
	}
}
