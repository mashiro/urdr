package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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
	if !p.Stopped || p.Err == nil || p.Failing != failing.Position || p.Since.IsZero() || p.UpdatedAt.IsZero() {
		t.Fatalf("the other process's progress = %+v, want stopped on %d", p, failing.Position)
	}

	u.fixed.Store(true)
	if err := otherLedger.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	// Await reports the stop until this process hears of the resume.
	eventually(t, "the projection resumes", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Position); err != nil {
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
	// The second to stop keeps the failure as the first recorded it.
	time.Sleep(10 * time.Millisecond)
	if p := projection(t, f.app, "ledger"); !p.Since.Equal(stopped.Since) {
		t.Errorf("since = %v, then %v; want it kept", stopped.Since, p.Since)
	}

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
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both processes resume", func() bool { return ledger.Err() == nil && otherLedger.Err() == nil })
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
	if err := ledger.Await(ctx, last.Position); err != nil {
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
	if p.GetFailing() != failing.Position || !p.GetStopped() || p.GetSince() == nil || p.GetUpdatedAt() == nil {
		t.Fatalf("progress = %v, want stopped on %d", p, failing.Position)
	}
	_, err = client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", Position: last.Position}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", Position: p.GetFailing()}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	skipped, err := ledger.Skipped(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0].Position != failing.Position || skipped[0].Error != p.GetError() {
		t.Errorf("skipped = %+v, want the event at %d with its error", skipped, failing.Position)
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
	if p := reactor(); p.Stopped || p.Failing != res.Position {
		t.Errorf("progress = %+v, want retrying the event at %d", p, res.Position)
	}
	fixed.Store(true)
	eventually(t, "the failure is forgotten", func() bool { return reactor().Err == nil })
}

func TestAFailureOnAnEventPassedIsNotRecorded(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	first := deposits(t, f, 1)
	second := deposits(t, f, 2)
	// Running transactions may hold the event back for a while.
	advance := func() {
		t.Helper()
		eventually(t, "the projection passes an event", func() bool {
			n, _, err := s.Advance(ctx, "p", 1, func(context.Context, *sql.Tx, []store.Record) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			return n == 1
		})
	}
	advance()

	if got, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: first.Position, Error: "late", Stopped: true}); err != nil || got.Name != "" {
		t.Errorf("ReportFailure on a passed event = %+v, %v; want nothing recorded", got, err)
	}
	retrying, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: second.Position, Error: "a", Stopped: false})
	if err != nil || retrying.Stopped || retrying.Since.IsZero() {
		t.Fatalf("ReportFailure = %+v, %v", retrying, err)
	}
	stopped, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: second.Position, Error: "b", Stopped: true})
	if err != nil || !stopped.Stopped || stopped.Error != "b" || !stopped.Since.Equal(retrying.Since) {
		t.Errorf("ReportFailure stopping = %+v, %v; want stopped, since kept", stopped, err)
	}
	kept, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: second.Position, Error: "c", Stopped: false})
	if err != nil || !kept.Stopped || kept.Error != "b" {
		t.Errorf("ReportFailure retrying = %+v, %v; want the stopped failure kept", kept, err)
	}

	advance()
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 0 {
		t.Errorf("failures = %+v, %v after passing the event; want none", failures, err)
	}
	if err := s.Resume(ctx, "p"); !errors.Is(err, store.ErrNotStopped) {
		t.Errorf("Resume = %v, want ErrNotStopped", err)
	}
}
