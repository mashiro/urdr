package urdr_test

import (
	"context"
	"database/sql"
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
	if err := otherLedger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the stopped process goes on", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Position); err != nil {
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

// stopOn records that projection stopped on the event at position,
// waiting while running transactions hold the event back.
func stopOn(ctx context.Context, t *testing.T, s store.Store, projection string, position uint64, reason string) store.Failure {
	t.Helper()
	var stopped store.Failure
	eventually(t, "the stop is recorded", func() bool {
		var err error
		if stopped, err = s.ReportFailure(ctx, store.Failure{Name: projection, Position: position, Error: reason, Stopped: true}); err != nil {
			t.Fatal(err)
		}
		return stopped.Name != ""
	})
	return stopped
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
			n, _, err := s.Advance(ctx, "p", 1, false, func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) error { return nil })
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
	if stopped := stopOn(ctx, t, s, "p", second.Position, "b"); !stopped.Stopped || stopped.Error != "b" || !stopped.Since.Equal(retrying.Since) {
		t.Errorf("ReportFailure stopping = %+v; want stopped, since kept", stopped)
	}
	if got, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: second.Position, Error: "c", Stopped: false}); err != nil || got.Name != "" {
		t.Errorf("ReportFailure retrying = %+v, %v; want nothing recorded", got, err)
	}
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 1 || !failures[0].Stopped || failures[0].Error != "b" {
		t.Errorf("failures = %+v, %v; want the stopped failure kept", failures, err)
	}

	advance()
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 0 {
		t.Errorf("failures = %+v, %v after passing the event; want none", failures, err)
	}
	if err := s.Resume(ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
		t.Errorf("Resume = %v, want ErrNotStopped", err)
	}
	if rs, err := s.Requests(ctx, store.RequestFilter{}); err != nil || len(rs) != 0 {
		t.Errorf("requests = %+v, %v; want no resume recorded", rs, err)
	}
}

func TestTheStoreSkipsOnlyTheEventAProjectionFailsOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	first := deposits(t, f, 1)
	second := deposits(t, f, 2)

	if err := s.SkipFailed(ctx, "p", 0, "ops"); !errors.Is(err, store.ErrNotFailing) {
		t.Errorf("SkipFailed without a failure = %v, want ErrNotFailing", err)
	}
	// A stop is recorded only on the next event the projection reads.
	if got, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: second.Position, Error: "x", Stopped: true}); err != nil || got.Name != "" {
		t.Errorf("ReportFailure stopping on a later event = %+v, %v; want nothing recorded", got, err)
	}
	stopped := stopOn(ctx, t, s, "p", first.Position, "w")
	// Stopping again on the event keeps when it began failing there.
	if again := stopOn(ctx, t, s, "p", first.Position, "x"); again.Error != "x" || !again.Since.Equal(stopped.Since) {
		t.Errorf("stopping again = %+v, want error x since %v", again, stopped.Since)
	}
	if err := s.SkipFailed(ctx, "p", second.Position, "ops"); !errors.Is(err, store.ErrNotFailing) {
		t.Errorf("SkipFailed on another event = %v, want ErrNotFailing", err)
	}
	if rs, err := s.Requests(ctx, store.RequestFilter{}); err != nil || len(rs) != 0 {
		t.Errorf("requests = %+v, %v; want no skip recorded", rs, err)
	}
	if err := s.SkipFailed(ctx, "p", 0, "ops"); err != nil {
		t.Fatal(err)
	}
	rs, err := s.Requests(ctx, store.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "p" || rs[0].Position != first.Position ||
		rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded || rs[0].FinishedAt.IsZero() {
		t.Errorf("requests = %+v, %v; want the skip by ops, succeeded", rs, err)
	}
	skipped, err := s.Skipped(ctx, "p")
	if err != nil || len(skipped) != 1 || skipped[0].Position != first.Position || skipped[0].Error != "x" {
		t.Errorf("skipped = %+v, %v; want the first event with its failure's error", skipped, err)
	}
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 0 {
		t.Errorf("failures = %+v, %v after skipping; want none", failures, err)
	}
}

func TestSeedingAReactorForgetsItsEarlierNamesFailures(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	res := deposits(t, f, 1)
	if err := s.Seed(ctx, "r", []string{"r"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReportFailure(ctx, store.Failure{Name: "r", Position: res.Position, Error: "down"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Seed(ctx, "r", []string{"r#0/2", "r#1/2"}); err != nil {
		t.Fatal(err)
	}
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 0 {
		t.Errorf("failures = %+v, %v after repartitioning; want none", failures, err)
	}
}

func TestAStopIsRecordedOnTheEventItStoppedOn(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	// The event before the failing one fails once more, when the events
	// before the failing one are applied again on their own.
	var calls atomic.Int32
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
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
		if p.Stopped && p.Failing == first.Position {
			t.Fatalf("progress = %+v, want stopped on %d", p, failing.Position)
		}
		return p.Stopped && p.Failing == failing.Position
	})
}
