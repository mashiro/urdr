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
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

type lostSkipReply struct {
	recovery.SkipDirectory
	losePrepare, loseFinish atomic.Bool
}

var errLostSkip = errors.New("lost operator reply")

func (d *lostSkipReply) PrepareSkip(ctx context.Context, s recovery.ViewSkip) error {
	if err := d.SkipDirectory.PrepareSkip(ctx, s); err != nil {
		return err
	}
	if d.losePrepare.Swap(false) {
		return errLostSkip
	}
	return nil
}

func (d *lostSkipReply) FinishSkip(ctx context.Context, s recovery.ViewSkip, result recovery.SkipResult) error {
	if err := d.SkipDirectory.FinishSkip(ctx, s, result); err != nil {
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
			p.view.AllowOmissions(d)
			p.migrated(t)
			first := p.put(t, "a", 5)
			second := p.put(t, "a", 7)
			stop := run(t, p.app)
			pos := endOf(t, first)
			eventually(t, "a recorded failure", func() bool {
				f, err := p.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
				return err == nil && f.GetFailure().GetPosition() == pos
			})
			skip := func(id string) (urdr.ViewResult, error) { return p.view.SkipFailed(ctx, pos, id, "operator") }
			if _, err := skip("op"); !errors.Is(err, errLostSkip) {
				t.Fatal(err)
			}
			stop()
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
			next.view.AllowOmissions(d)
			next.migrated(t)
			urdrtest.Run(t, next.app)
			for range 2 {
				result, err := next.view.SkipFailed(ctx, pos, "op", "operator")
				if err != nil || result != urdr.ViewOmitted {
					t.Fatal(result, err)
				}
			}
			if err := next.view.Await(ctx, second); err != nil {
				t.Fatal(err)
			}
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
	overBoth(t, func(t *testing.T, c urdr.Cell) {
		ctx := awaitCtx(t)
		b := &lostUpdate{books: newBooks(t)}
		p := processOn(b.books, b, c, "ledger", "v1", func(ctx context.Context, tx pgx.Tx, events []accountEnvelope) error {
			b.lost.Store(true)
			return applyTo("v1")(ctx, tx, events)
		}, urdr.WithMaxRetries(0))
		dir := recovery.SkipDirectory(t.TempDir())
		p.view.AllowOmissions(dir)
		p.migrated(t)
		token := p.put(t, "a", 4)
		urdrtest.Run(t, p.app)
		pos := endOf(t, token)
		eventually(t, "a lost commit reply", func() bool {
			f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
			return err == nil && f.GetFailure().GetPosition() == pos
		})
		b.lost.Store(true)
		if _, err := p.view.SkipFailed(ctx, pos, "recover", "operator"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		if result, err := p.view.SkipFailed(ctx, pos, "recover", "operator"); err != nil || result != urdr.ViewApplied {
			t.Fatal(result, err)
		}
		if err := p.view.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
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
	if err == nil && d.GetGrant().GetGrantId() != "" && d.GetFailure().GetPosition() != "" {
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
	overBoth(t, func(t *testing.T, c urdr.Cell) {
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
		p.view.AllowOmissions(d)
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
		if _, err := p.view.SkipFailed(ctx, pos, "op", "operator"); !errors.Is(err, errLostSkip) {
			t.Fatal(err)
		}
		grant := retry.GetGrant().GetGrantId()
		_, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "ledger@v1", GrantId: grant}.Build())
		wantCode(t, err, connect.CodeAborted)
		_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "ledger@v1", GrantId: grant}.Build())
		wantCode(t, err, connect.CodeAborted)
		if result, err := p.view.SkipFailed(ctx, pos, "op", "operator"); err != nil || result != urdr.ViewOmitted {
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
	candidate.view.AllowOmissions(d)
	candidate.migrated(t)
	urdrtest.Run(t, candidate.app)
	eventually(t, "failure while building", func() bool {
		f, err := candidate.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v2"}.Build())
		return err == nil && f.GetFailure().GetPosition() == pos
	})
	_, err := candidate.view.SkipFailed(ctx, pos, "op", "operator")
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
	if err := d.PrepareSkip(ctx, unrelated); err != nil {
		t.Fatal(err)
	}
	p.view.AllowOmissions(d)
	p.migrated(t)
	pos := endOf(t, p.put(t, "a", 5))
	urdrtest.Run(t, p.app)
	eventually(t, "stopped failure", func() bool {
		f, err := p.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "ledger@v1"}.Build())
		return err == nil && f.GetFailure().GetPosition() == pos
	})
	for range 2 {
		if _, err := p.view.SkipFailed(ctx, pos, "used", "operator"); connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatal(err)
		}
	}
	if result, err := p.view.SkipFailed(ctx, pos, "fresh", "operator"); err != nil || result != urdr.ViewOmitted {
		t.Fatal(result, err)
	}
}
