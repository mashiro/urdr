package urdr_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// asked is what one part of a command got from its context.
type asked struct {
	part string
	now  time.Time
	id   string
}

// The authorization, the Load and every run of the handler get the same time
// and the id made for the stream.
func TestACommandHasOneTimeAndItsStreamID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	var got []asked
	ask := func(ctx context.Context, part string) {
		got = append(got, asked{part, urdr.Now(ctx), urdr.StreamID(ctx)})
	}
	conflicted := false
	c := urdr.NewCommandWith(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(ctx context.Context, _ *testv1.NoopRequest) (struct{}, error) {
			ask(ctx, "load")
			return struct{}{}, nil
		},
		func(_ Account, ctx context.Context, _ *testv1.NoopRequest, _ struct{}) ([]*testv1.AccountEvent, error) {
			ask(ctx, "handler")
			if !conflicted {
				// Another command changes the stream, so this one runs again.
				conflicted = true
				if _, err := f.deposit.Execute(ctx, depositReq(urdr.StreamID(ctx), 5)); err != nil {
					return nil, err
				}
				ask(ctx, "handler after another command")
			}
			return urdr.Events(testv1.Withdrawn_builder{Amount: 1}.AccountEvent()), nil
		},
		urdr.WithNewID[*testv1.NoopRequest](urdr.NewID),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.NoopRequest) *connect.Error {
			ask(ctx, "authorization")
			return nil
		}))
	f.migrate(t)
	before := time.Now()
	res, err := c.Execute(ctx, &testv1.NoopRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if want := 5; len(got) != want {
		t.Fatalf("asked %d times, want %d: %+v", len(got), want, got)
	}
	for _, a := range got {
		if a.id != res.ID || a.id == "" {
			t.Errorf("%s: stream id %q, want %q", a.part, a.id, res.ID)
		}
		if !a.now.Equal(got[0].now) || a.now.Before(before) || a.now.After(time.Now()) {
			t.Errorf("%s: now is %v, want %v, during the command", a.part, a.now, got[0].now)
		}
	}
	if res.Version != 2 || res.State.Balance != 4 {
		t.Errorf("result = %+v, want the balance 4 at version 2", res)
	}
}

func TestOutsideACommandNowIsTheClock(t *testing.T) {
	t.Parallel()
	before := time.Now()
	if now := urdr.Now(t.Context()); now.Before(before) || now.After(time.Now()) {
		t.Errorf("now = %v, want the current time", now)
	}
	if id := urdr.StreamID(t.Context()); id != "" {
		t.Errorf("stream id = %q, want none", id)
	}
}

func TestACommandOnTwoStreamsHasTheFirstID(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var id string
	move := urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId,
		func(s urdr.Both[Account, Account], ctx context.Context, _ *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
			id = urdr.StreamID(ctx)
			return nil, nil, nil
		})
	f.migrate(t)
	if _, err := move.Execute(t.Context(), transferReq("a", "b", 1)); err != nil {
		t.Fatal(err)
	}
	if id != "a" {
		t.Errorf("stream id = %q, want a", id)
	}
}

// openFrom opens an account from a day on. Its email is the id of the stream.
func openFrom(day time.Time) urdr.Decide[Account, *testv1.AccountEvent, *testv1.NoopRequest] {
	return func(_ Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		if urdr.Now(ctx).Before(day) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "too early")
		}
		return urdr.Events(testv1.Opened_builder{Email: urdr.StreamID(ctx)}.AccountEvent()), nil
	}
}

func TestDecideTakesTheTimeAndTheID(t *testing.T) {
	t.Parallel()
	day := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	decide := openFrom(day)
	urdrtest.Decide(t, decide, nil, &testv1.NoopRequest{}, urdrtest.WithNow(day.Add(-time.Nanosecond))).
		ThenRejected(connect.CodeFailedPrecondition)
	urdrtest.Decide(t, decide, nil, &testv1.NoopRequest{}, urdrtest.WithID("made"), urdrtest.WithNow(day)).
		Then(testv1.Opened_builder{Email: "made"}.AccountEvent())
	// Without them there is no id, and the time is the clock's.
	urdrtest.Decide(t, openFrom(time.Now()), nil, &testv1.NoopRequest{}).
		Then(testv1.Opened_builder{}.AccountEvent())
}

// A command that a reaction sends in a test is authorized with them too.
func TestReactAuthorizesWithTheStreamID(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var id string
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithNewID[*testv1.OpenRequest](func() string { return "new" }),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) *connect.Error {
			id = urdr.StreamID(ctx)
			return nil
		}))
	r := urdr.NewAction(app, "opener")
	reacting.OnEvery(r, accounts, "opener", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		return open.SendAccepted(ctx, re.A, "open", &testv1.OpenRequest{})
	})
	if got := urdrtest.React(t, r, accounts, accountEvent("1", opened)); got.Err != nil {
		t.Fatal(got.Err)
	}
	if id != "new" {
		t.Errorf("stream id = %q, want new", id)
	}
}

// Scheduling authorizes a command with the id that the stream has once it runs.
func TestScheduleAtAuthorizesWithTheStreamID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	var mu sync.Mutex
	var ids []string
	open := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(_ Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.Opened_builder{Email: urdr.StreamID(ctx)}.AccountEvent()), nil
		},
		urdr.WithNewID[*testv1.NoopRequest](urdr.NewID),
		urdr.WithTargetRules[*testv1.NoopRequest]("test"),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.NoopRequest) *connect.Error {
			mu.Lock()
			defer mu.Unlock()
			ids = append(ids, urdr.StreamID(ctx))
			return nil
		}))
	f.migrate(t)
	if _, err := scheduleNew(ctx, open, "later", time.Now(), &testv1.NoopRequest{}); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	urdrtest.Settle(t, f.app)
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] {
		t.Fatalf("authorized with the ids %q, want one id twice", ids)
	}
	state, version, err := f.accounts.State(ctx, ids[0])
	if err != nil || version != 1 || state.Email != ids[0] {
		t.Errorf("state of the stream = %+v at %d, %v", state, version, err)
	}
}

func TestScheduleAtRefusesACommandWithoutAStream(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	_, err := scheduleNew(t.Context(), f.deposit, "later", time.Now(), depositReq("", 1))
	wantCode(t, err, connect.CodeInvalidArgument)
}
