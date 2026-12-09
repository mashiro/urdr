package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// ledgerApp is another process's app on the fixture's database, with the
// ledger projection registered as u projects it.
func ledgerApp(t *testing.T, f *fixture, u *unlucky, opts ...urdr.ProjectionOption) (*urdr.App, *urdr.Background) {
	t.Helper()
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	ledger := urdr.NewBackground(app, "ledger", opts...)
	urdr.On(ledger, accounts, u.project)
	return app, ledger
}

// projection returns the named projection's progress in the app's status.
func projection(t *testing.T, app *urdr.App, name string) urdr.Progress {
	t.Helper()
	s, err := app.Status(awaitCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Projections {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no projection %s in %+v", name, s)
	return urdr.Progress{}
}

func TestAProjectionStoppedInOneProcessIsResumedFromAnother(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	// The other process does not run the projection.
	other, otherLedger := ledgerApp(t, f, u)

	deposits(t, f, 1)
	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	p := projection(t, other, "ledger")
	if !p.Stopped || p.Err == nil || p.Failing.String() != localToken(failing.Token) || p.Since.IsZero() || p.UpdatedAt.IsZero() {
		t.Fatalf("the other process's progress = %+v, want stopped on %s", p, failing.Token)
	}

	u.fixed.Store(true)
	if err := otherLedger.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	// Await reports the stop until this process hears of the resume.
	eventually(t, "the projection resumes", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	if p := projection(t, other, "ledger"); p.Err != nil || p.Stopped {
		t.Errorf("progress = %+v after resuming, want it running", p)
	}
	wantCode(t, otherLedger.Resume(ctx), connect.CodeFailedPrecondition)
}

func TestEveryProcessStoppedOnTheEventResumes(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	other, otherLedger := ledgerApp(t, f, u)
	run(t, f.app)
	run(t, other)

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "both processes stop", func() bool { return ledger.Err() != nil && otherLedger.Err() != nil })
	stopped := projection(t, f.app, "ledger")

	if err := ledger.Resume(ctx); err != nil { // not fixed yet: both stop again
		t.Fatal(err)
	}
	eventually(t, "both processes stop again", func() bool {
		p := projection(t, f.app, "ledger")
		return ledger.Err() != nil && otherLedger.Err() != nil && p.Stopped && !p.Since.Equal(stopped.Since)
	})

	u.fixed.Store(true)
	if err := ledger.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both processes resume", func() bool { return ledger.Err() == nil && otherLedger.Err() == nil })
}

func TestAProcessStoppedOnAnEventAnotherPassesGoesOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	old := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, old.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	// A process with the fix (a rolling deploy) applies the event.
	fixed := &unlucky{}
	fixed.fixed.Store(true)
	other, otherLedger := ledgerApp(t, f, fixed)
	run(t, other)
	if err := otherLedger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the stopped process goes on", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
}

func TestRebuildingAStoppedProjectionResumesItEverywhere(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	other, otherLedger := ledgerApp(t, f, u, urdr.WithReset(resetLedger))

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	u.fixed.Store(true)
	if err := otherLedger.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the projection resumes", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3", got)
	}
	if p := projection(t, other, "ledger"); p.Err != nil {
		t.Errorf("progress = %+v after the rebuild, want no failure", p)
	}
}

func TestSkipFailedEventSkipsOnlyTheEventItNames(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := adminClient(t, f)

	deposits(t, f, 1)
	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	p := status.GetProjections()[0]
	if p.GetFailing() != localToken(failing.Token) || !p.GetStopped() || p.GetSince() == nil || p.GetUpdatedAt() == nil {
		t.Fatalf("progress = %v, want stopped on %s", p, failing.Token)
	}
	_, err = client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", EventKey: last.Token}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", EventKey: p.GetFailing()}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	skipped, err := ledger.Skipped(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0].Key.String() != localToken(failing.Token) || skipped[0].Error != p.GetError() {
		t.Errorf("skipped = %+v, want the event at %s with its error", skipped, failing.Token)
	}
}

func TestAReactorsFailureIsRecordedUntilItPasses(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var fixed atomic.Bool
	urdr.React(urdr.NewReactor(f.app, "notifier"), f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		if !fixed.Load() {
			return errors.New("the mail server is down")
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	other := urdr.New(f.another())
	urdr.NewStream[Account, *testv1.AccountEvent](other, "account")
	urdr.NewReactor(other, "notifier")

	res := deposits(t, f, 1)
	reactor := func() urdr.Progress {
		s, err := other.Status(awaitCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		return s.Reactors[0]
	}
	eventually(t, "the failure is recorded", func() bool { return reactor().Err != nil })
	if p := reactor(); p.Stopped || p.Failing.String() != localToken(res.Token) {
		t.Errorf("progress = %+v, want retrying the event at %s", p, res.Token)
	}
	fixed.Store(true)
	eventually(t, "the failure is forgotten", func() bool { return reactor().Err == nil })
}

func TestAStopIsRecordedOnTheEventItStoppedOn(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	// The event before the failing one fails once more, when the events
	// before the failing one are applied again on their own.
	var calls atomic.Int32
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		switch e.Event.GetDeposited().GetAmount() {
		case 13:
			return errors.New("unlucky")
		case 7:
			if calls.Add(1) == 2 {
				return errors.New("once")
			}
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)
	first := deposits(t, f, 7)
	failing := deposits(t, f, 13)
	run(t, f.app)
	eventually(t, "the projection stops on the failing event", func() bool {
		p := projection(t, f.app, "ledger")
		if p.Stopped && p.Failing.String() == localToken(first.Token) {
			t.Fatalf("progress = %+v, want stopped on %s", p, failing.Token)
		}
		return p.Stopped && p.Failing.String() == localToken(failing.Token)
	})
}
