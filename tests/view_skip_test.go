package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

type lostSkipReply struct {
	recovery.SkipDirectory
	losePrepare, loseFinish atomic.Bool
	replacement             recovery.SkipDirectory
}

var errLostSkip = errors.New("lost operator reply")

func (d *lostSkipReply) PrepareSkip(ctx context.Context, id string, s recovery.ViewSkip) error {
	if d.replacement != "" {
		return d.replacement.PrepareSkip(ctx, id, s)
	}
	if err := d.SkipDirectory.PrepareSkip(ctx, id, s); err != nil {
		return err
	}
	if d.losePrepare.Swap(false) {
		return errLostSkip
	}
	return nil
}

func (d *lostSkipReply) FinishSkip(ctx context.Context, id string, s recovery.ViewSkip, result recovery.SkipResult) error {
	if err := d.SkipDirectory.FinishSkip(ctx, id, s, result); err != nil {
		return err
	}
	if d.loseFinish.Swap(false) {
		return errLostSkip
	}
	return nil
}

func TestOmittingAFailedUpdate(t *testing.T) {
	for _, park := range []int{0, 16} {
		t.Run(map[int]string{0: "blocked", 16: "parked"}[park], func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			_, open := testStore(t)
			b := newBooks(t)
			var broken atomic.Bool
			broken.Store(true)
			p := process(b, open(), "v1", func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
				if broken.Load() {
					return errors.New("poison")
				}
				return applyTo("v1")(ctx, tx, batch)
			}, urdr.WithMaxParked(park), urdr.WithMaxBackoff(50*time.Millisecond))
			d := &lostSkipReply{SkipDirectory: recovery.SkipDirectory(t.TempDir())}
			d.losePrepare.Store(true)
			d.loseFinish.Store(true)
			if err := ops.AllowOmissions(t.Context(), p.view, d); err != nil {
				t.Fatal(err)
			}
			p.migrated(t)
			st, err := ops.ReadStatus(ctx, p.app)
			if err != nil || len(st.Ledgers) != 1 || st.Ledgers[0].Kind != ops.LedgerSkips || st.Ledgers[0].State != ops.LedgerReady {
				t.Fatalf("View skip ledger: %+v, %v", st.Ledgers, err)
			}
			first := p.put(t, "a", 5)
			second := p.put(t, "a", 7)
			stop := run(t, p.app)
			pos := endOf(t, first)
			eventually(t, "a recorded failure", func() bool {
				f, err := p.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
				return err == nil && f.GetFailure().GetPosition() == pos
			})
			skip := func(id string) (urdr.ViewResult, error) { return ops.OmitFailed(ctx, p.view, pos, id, "operator") }
			// The directory changes after registration, just before writing.
			d.replacement = recovery.SkipDirectory(t.TempDir())
			if _, err := d.replacement.Identity(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := skip("op"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("prepared a skip on an unrelated ledger: %v", err)
			}
			d.replacement = ""
			if _, err := skip("op"); !errors.Is(err, errLostSkip) {
				t.Fatal(err)
			}
			stop()
			checkOmissions(t, p.cell, "op", false)
			broken.Store(false)
			if b.total(t, "v1", "a") != 0 {
				t.Fatal("the update ran")
			}
			if _, err := skip("competing"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal(err)
			}
			if _, err := skip("op"); !errors.Is(err, errLostSkip) {
				t.Fatal(err)
			}
			next := process(b, open(), "v1", nil, urdr.WithMaxParked(park))
			if err := ops.AllowOmissions(t.Context(), next.view, d); err != nil {
				t.Fatal(err)
			}
			next.migrated(t)
			urdrtest.Run(t, next.app)
			for range 2 {
				result, err := ops.OmitFailed(ctx, next.view, pos, "op", "operator")
				if err != nil || result != urdr.ViewOmitted {
					t.Fatal(result, err)
				}
			}
			if err := next.view.Await(ctx, second); err != nil {
				t.Fatal(err)
			}
			checkOmissions(t, next.cell, "", true)
			next.wantStatus(t, first, urdr.AppliedOmitted)
			next.wantList(t, "a", second, 7)
		})
	}
}

// The business update and its evidence committed, but the handler was told
// the transaction failed. Losing the reply to Omit must be safe too.
type lostUpdate struct {
	*books
	lost atomic.Bool
}

func (b *lostUpdate) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	if err := b.books.Transact(ctx, fn); err != nil {
		return err
	}
	if b.lost.Swap(false) {
		return errLostSkip
	}
	return nil
}

func TestOperatorRecoversAnAppliedUpdate(t *testing.T) {
	t.Parallel()
	onCell(t, func(t *testing.T, c urdr.Cell) {
		ctx := awaitCtx(t)
		b := &lostUpdate{books: newBooks(t)}
		p := processOn(b.books, b, c, "ledger", "v1", func(ctx context.Context, tx pgx.Tx, events []accountEnvelope) error {
			b.lost.Store(true)
			return applyTo("v1")(ctx, tx, events)
		}, urdr.WithMaxRetries(0))
		dir := recovery.SkipDirectory(t.TempDir())
		if err := ops.AllowOmissions(t.Context(), p.view, dir); err != nil {
			t.Fatal(err)
		}
		p.migrated(t)
		token := p.put(t, "a", 4)
		urdrtest.Run(t, p.app)
		pos := endOf(t, token)
		eventually(t, "a lost commit reply", func() bool {
			f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
			return err == nil && f.GetFailure().GetPosition() == pos
		})
		b.lost.Store(true)
		if _, err := ops.OmitFailed(ctx, p.view, pos, "recover", "operator"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		if result, err := ops.OmitFailed(ctx, p.view, pos, "recover", "operator"); err != nil || result != urdr.ViewApplied {
			t.Fatal(result, err)
		}
		if err := p.view.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
		checkOmissions(t, c, "", false)
		p.wantStatus(t, token, urdr.AppliedAll)
		p.wantList(t, "a", token, 4)
	})
}

type heldViewRetry struct {
	urdr.Cell
	retry   chan *v.PullDeliveryResponse
	release chan struct{}
}

func (c *heldViewRetry) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := c.Cell.PullDelivery(ctx, r)
	if err == nil && d.GetGrant().GetGrantId() != "" && len(d.GetFailures()) > 0 {
		select {
		case c.retry <- d:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return d, err
}

func TestAnOmissionRevokesTheOutstandingRetry(t *testing.T) {
	t.Parallel()
	onCell(t, func(t *testing.T, c urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		held := &heldViewRetry{c, make(chan *v.PullDeliveryResponse, 1), make(chan struct{})}
		var calls atomic.Int64
		p := process(b, held, "v1", func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
			if calls.Add(1) == 1 {
				return errors.New("first attempt failed")
			}
			return applyTo("v1")(ctx, tx, batch)
		})
		d := &lostSkipReply{SkipDirectory: recovery.SkipDirectory(t.TempDir())}
		d.losePrepare.Store(true)
		if err := ops.AllowOmissions(t.Context(), p.view, d); err != nil {
			t.Fatal(err)
		}
		p.migrated(t)
		token := p.put(t, "a", 4)
		urdrtest.Run(t, p.app)
		var retry *v.PullDeliveryResponse
		select {
		case retry = <-held.retry:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		pos := endOf(t, token)
		if _, err := ops.OmitFailed(ctx, p.view, pos, "op", "operator"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		grant := retry.GetGrant().GetGrantId()
		_, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "ledger@v1", GrantId: grant}.Build())
		wantCode(t, err, connect.CodeAborted)
		_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "ledger@v1", GrantId: grant}.Build())
		wantCode(t, err, connect.CodeAborted)
		if result, err := ops.OmitFailed(ctx, p.view, pos, "op", "operator"); err != nil || result != urdr.ViewOmitted {
			t.Fatal(result, err)
		}
		close(held.release)
		if err := p.view.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
		p.wantStatus(t, token, urdr.AppliedOmitted)
		if calls.Load() != 1 || b.total(t, "v1", "a") != 0 {
			t.Fatal("a late attempt reached the handler")
		}
	})
}

func TestNoOmissionsWhileBuilding(t *testing.T) {
	ctx := awaitCtx(t)
	_, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil).migrated(t)
	pos := endOf(t, p.put(t, "a", 5))
	candidate := process(b, open(), "v2", func(context.Context, pgx.Tx, []accountEnvelope) error {
		return errors.New("poison")
	})
	d := &lostSkipReply{SkipDirectory: recovery.SkipDirectory(t.TempDir())}
	d.losePrepare.Store(true)
	if err := ops.AllowOmissions(t.Context(), candidate.view, d); err != nil {
		t.Fatal(err)
	}
	candidate.migrated(t)
	urdrtest.Run(t, candidate.app)
	eventually(t, "failure while building", func() bool {
		f, err := candidate.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v2"}.Build())
		return err == nil && f.GetFailure().GetPosition() == pos
	})
	_, err := ops.OmitFailed(ctx, candidate.view, pos, "op", "operator")
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !d.losePrepare.Load() {
		t.Fatalf("private generation reserved an omission: %v", err)
	}
}

func TestConflictingLedgerEntryLeavesTheFailureAvailable(t *testing.T) {
	ctx := awaitCtx(t)
	_, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", func(context.Context, pgx.Tx, []accountEnvelope) error {
		return errors.New("poison")
	}, urdr.WithMaxRetries(0))
	d := recovery.SkipDirectory(t.TempDir())
	unrelated := recovery.ViewSkip{Source: "another", Epoch: recovery.NewEpoch(), View: "ledger", Generation: "id", Position: "previous", Operation: "used"}
	if err := d.PrepareSkip(ctx, skipLedgerID(t, d), unrelated); err != nil {
		t.Fatal(err)
	}
	if err := ops.AllowOmissions(t.Context(), p.view, d); err != nil {
		t.Fatal(err)
	}
	p.migrated(t)
	pos := endOf(t, p.put(t, "a", 5))
	urdrtest.Run(t, p.app)
	eventually(t, "stopped failure", func() bool {
		f, err := p.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
		return err == nil && f.GetFailure().GetPosition() == pos
	})
	for range 2 {
		if _, err := ops.OmitFailed(ctx, p.view, pos, "used", "operator"); connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatal(err)
		}
	}
	checkOmissions(t, p.cell, "", false)
	if result, err := ops.OmitFailed(ctx, p.view, pos, "fresh", "operator"); err != nil || result != urdr.ViewOmitted {
		t.Fatal(result, err)
	}
}

func checkOmissions(t *testing.T, c urdr.Cell, op string, omitted bool) {
	t.Helper()
	out, err := c.ReadView(t.Context(), v.ReadViewRequest_builder{View: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	s := out.GetState()
	ids := s.GetOmissions()
	if (op == "" && len(ids) != 0) || (op != "" && (len(ids) != 1 || ids[0] != op)) || (len(s.GetOmitted()) > 0) != omitted {
		t.Fatalf("want reservation %q, omitted %t, got %v", op, omitted, s)
	}
}

func TestAnActionWaitingForAnUpdatePreventsOmission(t *testing.T) {
	t.Parallel()
	onCell(t, func(t *testing.T, c urdr.Cell) {
		ctx := awaitCtx(t)
		p := process(newBooks(t), c, "v1", func(context.Context, pgx.Tx, []accountEnvelope) error {
			return errors.New("poison")
		}, urdr.WithMaxRetries(0))
		if err := ops.AllowOmissions(t.Context(), p.view, recovery.SkipDirectory(t.TempDir())); err != nil {
			t.Fatal(err)
		}
		a := urdr.NewAction(p.app, "notices", urdr.WithMaxParked(2))
		urdr.On(a, p.accounts, (*testv1.AccountEvent).GetDeposited, "notice", func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithPublicView(p.view))
		p.migrated(t)
		pos := endOf(t, p.put(t, "a", 5))
		urdrtest.Run(t, p.app)
		eventually(t, "the failure and the wait", func() bool {
			f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
			w := parked(t, c, "notices")
			return err == nil && f.GetFailure().GetPosition() == pos && len(w) == 1 && w[0].GetWaiting()
		})
		if _, err := ops.OmitFailed(ctx, p.view, pos, "blocked", "operator"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("omission despite pending Action: %v", err)
		}
		checkOmissions(t, c, "", false)
	})
}

type interruptedRelease struct {
	urdr.Cell
	after bool
	stop  atomic.Bool
}

func (c *interruptedRelease) ReleaseOmission(ctx context.Context, r *v.ReleaseOmissionRequest) (*v.ReleaseOmissionResponse, error) {
	if !c.stop.Swap(false) {
		return c.Cell.ReleaseOmission(ctx, r)
	}
	if c.after {
		if _, err := c.Cell.ReleaseOmission(ctx, r); err != nil {
			return nil, err
		}
	}
	return nil, errLostSkip
}

func TestInterruptedOmissionRelease(t *testing.T) {
	t.Parallel()
	onCell(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		c := &interruptedRelease{Cell: cell}
		p := process(newBooks(t), c, "v1", func(context.Context, pgx.Tx, []accountEnvelope) error { return errors.New("poison") }, urdr.WithMaxRetries(0))
		if err := ops.AllowOmissions(t.Context(), p.view, recovery.SkipDirectory(t.TempDir())); err != nil {
			t.Fatal(err)
		}
		p.migrated(t)
		pos := endOf(t, p.put(t, "a", 5))
		skip := func(op string) (urdr.ViewResult, error) { return ops.OmitFailed(ctx, p.view, pos, op, "actor") }
		// No failure yet. Drop the cancellation request before it reaches the Cell.
		c.stop.Store(true)
		if _, err := skip("early"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		checkOmissions(t, cell, "early", false)
		urdrtest.Run(t, p.app)
		eventually(t, "a failure after cancellation", func() bool {
			f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
			return err == nil && f.GetFailure().GetPosition() == pos
		})
		if _, err := skip("early"); err == nil {
			t.Fatal("a late retry omitted a new failure")
		}
		checkOmissions(t, cell, "", false)
		// Lose the reply after both the decision and release have committed.
		c.after = true
		c.stop.Store(true)
		if _, err := skip("later"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		checkOmissions(t, cell, "", true)
		if result, err := skip("later"); err != nil || result != urdr.ViewOmitted {
			t.Fatal(result, err)
		}
	})
}
