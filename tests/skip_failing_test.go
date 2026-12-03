package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// outage is the error a handler returns while a service it needs is down.
var outage = connect.NewError(connect.CodeUnavailable, "the rates service is down")

func TestAPlainErrorFromAHandlerIsNotRecordedUnderTheCommandID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	var calls atomic.Int32
	cause := errors.New("the rates service is down")
	flaky := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			if calls.Add(1) == 1 {
				return nil, cause
			}
			return nil, nil
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId))
	req := testv1.NoopRequest_builder{AccountId: "1", CommandId: "k"}.Build()

	_, err := flaky.Execute(ctx, req)
	wantCode(t, err, connect.CodeInternal)
	if !errors.Is(err, cause) {
		t.Errorf("err = %v, want the handler's error as its cause", err)
	}
	if ce := new(connect.Error); errors.As(err, &ce) && ce.Message() != "internal error" {
		t.Errorf("message = %q, want the error's text kept from the client", ce.Message())
	}
	// A retry with the same id runs again rather than replaying the failure.
	if _, err := flaky.Execute(ctx, req); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

// rates projects the ledger, failing with Unavailable on a deposit of 13
// while down holds.
type rates struct{ down atomic.Bool }

func (r *rates) project(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if r.down.Load() && e.Event.GetDeposited().GetAmount() == 13 {
		return outage
	}
	return projectLedger(ctx, tx, e)
}

func TestAProjectionRetriesAnUnavailableEventUntilItPasses(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	r := &rates{}
	r.down.Store(true)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, r.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)

	before := deposits(t, f, 1)
	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the failure is recorded", func() bool { return projection(t, f.app, "ledger").Err != nil })
	if p := projection(t, f.app, "ledger"); p.Stopped || p.Failing != failing.Position {
		t.Errorf("progress = %+v, want retrying the event at %d", p, failing.Position)
	}
	if ledger.Err() != nil {
		t.Errorf("Err = %v, want none: the projection did not stop", ledger.Err())
	}
	// The events before the failing one are applied while it retries.
	if err := ledger.Await(ctx, before.Position); err != nil {
		t.Fatal(err)
	}

	r.down.Store(false)
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	if p := projection(t, f.app, "ledger"); p.Err != nil {
		t.Errorf("progress = %+v after the outage, want no failure", p)
	}
}

func TestARetryingProjectionSkipsTheEventItFailsOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	r := &rates{}
	r.down.Store(true)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, r.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := adminClient(t, f)

	deposits(t, f, 1)
	failing := deposits(t, f, 13)
	last := deposits(t, f, 2)
	eventually(t, "the failure is recorded", func() bool { return projection(t, f.app, "ledger").Failing == failing.Position })
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger", Position: failing.Position}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	skipped, err := ledger.Skipped(ctx)
	if err != nil || len(skipped) != 1 || skipped[0].Position != failing.Position {
		t.Fatalf("skipped = %+v, %v; want the event at %d", skipped, err, failing.Position)
	}
	r.down.Store(false)
	if err := ledger.Retry(ctx, failing.Position); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM ledger`).Scan(&n); err != nil || n != 3 {
		t.Errorf("ledger rows = %d, %v; want every deposit", n, err)
	}
}

// stuckReactor is a reactor whose reaction fails on account "stuck" while
// stuck holds, recording the accounts it reacted to.
type stuckReactor struct {
	stuck atomic.Bool
	// tries counts the reactions that failed.
	tries atomic.Int32
	mu    sync.Mutex
	seen  []string
}

func (s *stuckReactor) react(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
	if r.ID == "stuck" && s.stuck.Load() {
		s.tries.Add(1)
		return errors.New("the mail server rejects it")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen = append(s.seen, r.ID)
	return nil
}

func (s *stuckReactor) reacted(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, x := range s.seen {
		if x == id {
			return true
		}
	}
	return false
}

func TestAReactorSkipsTheEventItKeepsFailingOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	s := &stuckReactor{}
	s.stuck.Store(true)
	mail := urdr.NewReactor(f.app, "mail")
	urdr.React(mail, f.accounts, s.react)
	f.migrate(t)
	run(t, f.app)

	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("next", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction fails", func() bool { return mail.Err() != nil })
	wantCode(t, mail.SkipFailed(ctx, stuck.Position+1), connect.CodeFailedPrecondition)
	if err := mail.SkipFailed(ctx, stuck.Position); err != nil {
		t.Fatal(err)
	}
	// It goes on at once, without waiting out its backoff.
	eventually(t, "the next event is reacted to", func() bool { return s.reacted("next") })
	skipped, err := mail.Skipped(ctx)
	if err != nil || len(skipped) != 1 || skipped[0].Position != stuck.Position || skipped[0].Error == "" {
		t.Fatalf("skipped = %+v, %v; want the stuck event with its error", skipped, err)
	}
	rs, err := f.another().Requests(ctx, store.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "mail" || rs[0].Position != stuck.Position {
		t.Errorf("requests = %+v, %v; want the skip", rs, err)
	}
	wantCode(t, mail.SkipFailed(ctx, 0), connect.CodeFailedPrecondition)

	s.stuck.Store(false)
	if err := mail.Retry(ctx, stuck.Position); err != nil {
		t.Fatal(err)
	}
	if !s.reacted("stuck") {
		t.Error("the retry did not react to the skipped event")
	}
}

func TestAReactorGivesUpOnAnEventAfterAWhile(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	s := &stuckReactor{}
	s.stuck.Store(true)
	mail := urdr.NewReactor(f.app, "mail", urdr.WithGiveUpAfter(300*time.Millisecond))
	urdr.React(mail, f.accounts, s.react)
	f.migrate(t)
	run(t, f.app)

	start := time.Now() // before the reaction can first fail
	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("next", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the next event is reacted to", func() bool { return s.reacted("next") })
	if since := time.Since(start); since < 300*time.Millisecond {
		t.Errorf("gave up after %v, want 300ms", since)
	}
	skipped, err := mail.Skipped(ctx)
	if err != nil || len(skipped) != 1 || skipped[0].Position != stuck.Position || skipped[0].Error == "" {
		t.Fatalf("skipped = %+v, %v; want the stuck event with its error", skipped, err)
	}
	rs, err := f.another().Requests(ctx, store.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Actor != "urdr" || rs[0].Position != stuck.Position {
		t.Errorf("requests = %+v, %v; want the skip by urdr", rs, err)
	}
	// Err clears once the run with the next event is recorded, which can be
	// after the reaction to it.
	eventually(t, "Err is nil once it went on", func() bool { return mail.Err() == nil })

	s.stuck.Store(false)
	if err := mail.Retry(ctx, stuck.Position); err != nil {
		t.Fatal(err)
	}
	if !s.reacted("stuck") {
		t.Error("the retry did not react to the event given up on")
	}
	if v := panics(func() { urdr.WithGiveUpAfter(0) }); v == nil {
		t.Error("WithGiveUpAfter(0) did not panic")
	}
}

func TestAFailingReactionBacksOffWhileOtherCommandsCommit(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	s := &stuckReactor{}
	s.stuck.Store(true)
	urdr.React(urdr.NewReactor(f.app, "mail"), f.accounts, s.react)
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("stuck", 1)); err != nil {
		t.Fatal(err)
	}
	// Commits elsewhere wake the reactor (on SQLite, any commit does), but
	// do not cut its backoff short: tries at 0, 0.1, 0.3, 0.7 and 1.5 s.
	deadline := time.Now().Add(2 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if _, err := f.deposit.Execute(ctx, depositReq(fmt.Sprintf("other-%d", i), 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := s.tries.Load(); n > 6 {
		t.Errorf("the reaction was tried %d times in 2 s, want it to back off", n)
	}
}

// unrecorded is a store that cannot record failures, as one whose
// database has turned read-only.
type unrecorded struct{ store.Store }

func (unrecorded) ReportFailure(context.Context, store.Failure) (store.Failure, error) {
	return store.Failure{}, errors.New("the database is read-only")
}

func TestAFailingReactionBacksOffWhenItsFailureCannotBeRecorded(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	_, another := testStore(t)
	app := urdr.New(unrecorded{another()})
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	s := &stuckReactor{}
	s.stuck.Store(true)
	urdr.React(urdr.NewReactor(app, "mail"), accounts, s.react)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, app)

	if _, err := deposit.Execute(ctx, depositReq("stuck", 1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if n := s.tries.Load(); n > 5 {
		t.Errorf("the reaction was tried %d times in 1 s, want it to back off", n)
	}
}

func TestSkipFailedEventSkipsTheEventAReactorPartitionFailsOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	s := &stuckReactor{}
	s.stuck.Store(true)
	mail := urdr.NewReactor(f.app, "mail", urdr.WithPartitions(2))
	urdr.React(mail, f.accounts, s.react)
	f.migrate(t)
	run(t, f.app)
	client := adminClient(t, f)

	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	var failing *urdrv1.Progress
	eventually(t, "the partition's failure is recorded", func() bool {
		status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range status.GetReactors() {
			if p.GetFailing() == stuck.Position {
				failing = p
			}
		}
		return failing != nil
	})
	_, err = client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "mail", Position: stuck.Position}.Build())
	wantCode(t, err, connect.CodeNotFound) // a partitioned reactor's partitions are named
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: failing.GetName(), Position: stuck.Position}.Build()); err != nil {
		t.Fatal(err)
	}
	// The stuck stream's later events are reacted to.
	if _, err := f.deposit.Execute(ctx, depositReq("stuck", 2)); err != nil {
		t.Fatal(err)
	}
	s.stuck.Store(false)
	eventually(t, "the stream's next event is reacted to", func() bool { return s.reacted("stuck") })
	skipped, err := mail.Skipped(ctx)
	if err != nil || len(skipped) != 1 || skipped[0].Position != stuck.Position {
		t.Errorf("skipped = %+v, %v; want the stuck event under the reactor's name", skipped, err)
	}
	_, err = client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: failing.GetName()}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
}

func TestTheStoreSkipsOnlyTheEventAReactorPartitionFailsOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	deposits(t, f, 1) // another partition's, before the failing one
	failing := deposits(t, f, 2)
	after := deposits(t, f, 3)

	if err := s.SkipReaction(ctx, "r", "r#0/2", 0, "ops"); !errors.Is(err, store.ErrNotFailing) {
		t.Errorf("SkipReaction without a failure = %v, want ErrNotFailing", err)
	}
	if _, err := s.ReportFailure(ctx, store.Failure{Name: "r#0/2", Position: failing.Position, Error: "down"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SkipReaction(ctx, "r", "r#0/2", after.Position, "ops"); !errors.Is(err, store.ErrNotFailing) {
		t.Errorf("SkipReaction on another event = %v, want ErrNotFailing", err)
	}
	if err := s.SkipReaction(ctx, "r", "r#0/2", 0, "ops"); err != nil {
		t.Fatal(err)
	}
	skipped, err := s.Skipped(ctx, "r")
	if err != nil || len(skipped) != 1 || skipped[0].Position != failing.Position || skipped[0].Error != "down" {
		t.Errorf("skipped = %+v, %v; want the event under the reactor's name with its error", skipped, err)
	}
	rs, err := s.Requests(ctx, store.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "r#0/2" || rs[0].Position != failing.Position ||
		rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded {
		t.Errorf("requests = %+v, %v; want the skip by ops under the partition's name", rs, err)
	}
	if failures, err := s.Failures(ctx); err != nil || len(failures) != 0 {
		t.Errorf("failures = %+v, %v after skipping; want none", failures, err)
	}
	// The partition passed the other partition's event and the skipped one.
	if reached, err := s.Reached(ctx, "r#0/2", failing.Position); err != nil || !reached {
		t.Errorf("reached = %v, %v; want the partition past the skipped event", reached, err)
	}
	if reached, err := s.Reached(ctx, "r#0/2", after.Position); err != nil || reached {
		t.Errorf("reached the event after = %v, %v; want not yet", reached, err)
	}
	// A failure recorded on an event the partition passed is not skipped.
	if _, err := s.ReportFailure(ctx, store.Failure{Name: "r#0/2", Position: failing.Position, Error: "late"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SkipReaction(ctx, "r", "r#0/2", failing.Position, "ops"); !errors.Is(err, store.ErrNotFailing) {
		t.Errorf("SkipReaction on a passed event = %v, want ErrNotFailing", err)
	}
}

func TestTheStoreSkipsTheEventAProjectionRetries(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	first := deposits(t, f, 1)

	if _, err := s.ReportFailure(ctx, store.Failure{Name: "p", Position: first.Position, Error: "down"}); err != nil {
		t.Fatal(err)
	}
	// Running transactions may hold the event back for a moment.
	eventually(t, "the skip goes through", func() bool {
		err := s.SkipFailed(ctx, "p", first.Position, "ops")
		if err != nil && !errors.Is(err, store.ErrNotFailing) {
			t.Fatal(err)
		}
		return err == nil
	})
	if reached, err := s.Reached(ctx, "p", first.Position); err != nil || !reached {
		t.Errorf("reached = %v, %v; want the projection past the skipped event", reached, err)
	}
}
