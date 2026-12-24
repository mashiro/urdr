package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/recovery"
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
			a := urdr.NewAction(src.app, "payments")
			if err := a.RecordWork(ctx, ledger); err != nil {
				t.Fatal(err)
			}
			var chose atomic.Bool
			result := make(chan error, 1)
			urdr.On(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				target, err := urdr.ActionStepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) { return depositReq("target", e.GetAmount()), nil })
				if err == nil {
					chose.Store(true)
					_, err = trackedDeposit(calls).SendAction(ctx, a, "credit", target)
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
