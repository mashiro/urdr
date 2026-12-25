package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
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
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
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
type stuckReactor struct {
	stuck atomic.Bool
	// tries counts the reactions that failed.
	tries atomic.Int32
	mu    sync.Mutex
	seen  []string
}

func (s *stuckReactor) react(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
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

// skips lists the events that operators or WithGiveUpAfter gave up on.
func skips(t *testing.T, c urdr.Cell, name string) []cellstate.Request {
	t.Helper()
	rs, _, err := cellstate.Requests(t.Context(), c, cellstate.RequestFilter{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(rs, func(r cellstate.Request) bool { return r.Kind != cellstate.RequestSkipFailed })
}

// Every Cell can store and send the error, whatever the handler returns.
func TestTheErrorOfASkippedEventIsBounded(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	mail := urdr.NewAction(f.app, "mail", urdr.WithGiveUpAfter(time.Millisecond))
	reacting.OnEvery(mail, f.accounts, "mail", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		return errors.New("never\xff" + strings.Repeat("x", 5000))
	}, urdr.WithOptionalProcessing())
	f.migrate(t)
	run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := mail.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	rs := skips(t, f.cell, "mail")
	if len(rs) == 0 || !strings.Contains(rs[0].Error, "neverx") || len(rs[0].Error) > 4096 {
		t.Fatalf("recorded %+v", rs)
	}
}

func TestAReactorSkipsTheEventItKeepsFailingOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	s := &stuckReactor{}
	s.stuck.Store(true)
	mail := urdr.NewAction(f.app, "mail")
	reacting.OnEvery(mail, f.accounts, "mail", s.react, urdr.WithOptionalProcessing())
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
	wantCode(t, ops.SkipFailed(ctx, mail, nextPosition(t, endOf(t, stuck.Token))), connect.CodeFailedPrecondition)
	at, err := store.ParsePosition(endOf(t, stuck.Token))
	if err != nil {
		t.Fatal(err)
	}
	foreign, earlier := at, at
	foreign.Source, earlier.Epoch = "foreign", "earlier"
	for _, bad := range []string{at.Key, foreign.String(), earlier.String(), stuck.Token} {
		wantCode(t, ops.SkipFailed(ctx, mail, bad), connect.CodeInvalidArgument)
	}
	if err := ops.SkipFailed(ctx, mail, endOf(t, stuck.Token)); err != nil {
		t.Fatal(err)
	}
	// It goes on at once, without waiting out its backoff.
	eventually(t, "the next event is reacted to", func() bool { return s.reacted("next") })
	rs, _, err := cellstate.Requests(ctx, f.cell, cellstate.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != cellstate.RequestSkipFailed || rs[0].Name != "mail" || rs[0].Position != endOf(t, stuck.Token) || rs[0].Error == "" {
		t.Errorf("requests = %+v, %v; want the skip", rs, err)
	}
	wantCode(t, ops.SkipFailed(ctx, mail, ""), connect.CodeFailedPrecondition)
}

func TestAReactorGivesUpOnAnEventAfterAWhile(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	ctx := awaitCtx(t)
	s := &stuckReactor{}
	s.stuck.Store(true)
	mail := urdr.NewAction(f.app, "mail", urdr.WithGiveUpAfter(300*time.Millisecond))
	reacting.OnEvery(mail, f.accounts, "mail", s.react, urdr.WithOptionalProcessing())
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
	eventually(t, "the other stream is reacted to", func() bool { return s.reacted("next") })
	if err := mail.Await(ctx, stuck.Token); err != nil {
		t.Fatal(err)
	}
	if since := time.Since(start); since < 300*time.Millisecond {
		t.Errorf("gave up after %v, want 300ms", since)
	}
	rs, _, err := cellstate.Requests(ctx, f.cell, cellstate.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Kind != cellstate.RequestSkipFailed || rs[0].Actor != "urdr" || rs[0].Position != endOf(t, stuck.Token) || rs[0].Error == "" {
		t.Errorf("requests = %+v, %v; want the skip by urdr", rs, err)
	}
	// Err clears once the run with the next event is recorded, which can be
	// after the reaction to it.
	eventually(t, "Err is nil once it went on", func() bool { return mail.Err() == nil })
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
	reacting.OnEvery(urdr.NewAction(f.app, "mail"), f.accounts, "mail", s.react, urdr.WithOptionalProcessing())
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("stuck", 1)); err != nil {
		t.Fatal(err)
	}
	// Commits elsewhere wake the group (on SQLite, any commit does), but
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
type unrecorded struct{ urdr.Cell }

func (u unrecorded) ApplyState(ctx context.Context, r *urdrv1.ApplyStateRequest) (*urdrv1.ApplyStateResponse, error) {
	if r.GetSubscriber() != "" {
		return nil, errors.New("the database is read-only")
	}
	return u.Cell.ApplyState(ctx, r)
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
	reacting.OnEvery(urdr.NewAction(app, "mail"), accounts, "mail", s.react, urdr.WithOptionalProcessing())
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
	mail := urdr.NewAction(f.app, "mail", urdr.WithWorkers(2))
	reacting.OnEvery(mail, f.accounts, "mail", s.react, urdr.WithOptionalProcessing())
	f.migrate(t)
	run(t, f.app)
	client := adminClient(t, f)

	stuck, err := f.deposit.Execute(ctx, depositReq("stuck", 1))
	if err != nil {
		t.Fatal(err)
	}
	var failing *urdrv1.Progress
	eventually(t, "the failure is recorded", func() bool {
		status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range status.GetReactors() {
			if p.GetFailing() == endOf(t, stuck.Token) {
				failing = p
			}
		}
		return failing != nil
	})
	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: failing.GetName(), Position: endOf(t, stuck.Token)}.Build()); err != nil {
		t.Fatal(err)
	}
	// The stuck stream's later events are reacted to.
	if _, err := f.deposit.Execute(ctx, depositReq("stuck", 2)); err != nil {
		t.Fatal(err)
	}
	s.stuck.Store(false)
	eventually(t, "the stream's next event is reacted to", func() bool { return s.reacted("stuck") })
	if rs := skips(t, f.cell, "mail"); len(rs) != 1 || rs[0].Position != endOf(t, stuck.Token) {
		t.Errorf("skipped = %+v; want the stuck event under the group's name", rs)
	}
	_, err = client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: failing.GetName()}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
}
