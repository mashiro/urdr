package urdr_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/urdrtest"
)

// release starts a process of the application whose "mailer" relay has the given
// options and publishes the accounts to b. Without b it publishes no stream.
func release(t *testing.T, f *fixture, b publish.Publisher, opts ...urdr.GroupOption) (*urdr.App, *urdr.Relay) {
	t.Helper()
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var mailer *urdr.Relay
	if b == nil {
		mailer = reacting.NewRelay(app, "mailer", opts...)
	} else {
		mailer = urdr.NewRelay(app, "mailer", b, opts...)
		urdr.Publish(mailer, accounts)
	}
	if err := app.Migrate(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	return app, mailer
}

// publisherFunc publishes with a function.
type publisherFunc func(context.Context, []publish.Message) error

func (f publisherFunc) Publish(ctx context.Context, m []publish.Message) error { return f(ctx, m) }

// While an old release that does not publish a stream still runs, the new
// release publishes every event stored after it migrated.
func TestAnOlderHandlerVersionPassesNoEvents(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	old, _ := release(t, f, nil, urdr.WithHandlerVersion(1))
	// The witness shares the old process, not the version.
	seen := reacting.NewRelay(old, "witness")
	run(t, old)

	var got broker
	next, _ := release(t, f, &got, urdr.WithHandlerVersion(2))
	// The new release writes before it publishes, as a server does on startup.
	// The old process is polling all the while.
	var want []string
	for i := range int64(20) {
		res := deposits(t, f, i+1)
		if err := seen.Await(awaitCtx(t), res.Token); err != nil {
			t.Fatal(err)
		}
		want = append(want, endOf(t, res.Token))
	}
	run(t, next)
	urdrtest.Settle(t, next)
	keys := ids(got.messages())
	slices.Sort(keys)
	slices.Sort(want)
	if !slices.Equal(keys, want) {
		t.Errorf("the new release published %d of %d events", len(keys), len(want))
	}
	if p := reactor(t, next, "mailer"); p.HandlerVersion != 2 {
		t.Errorf("handler version = %d, want 2", p.HandlerVersion)
	}
}

// A publisher of the old release that finishes after the change neither
// passes its event nor gives up on it.
func TestAnEventHeldAcrossAVersionIsPublishedAgain(t *testing.T) {
	t.Parallel()
	for name, result := range map[string]error{"done": nil, "skipped": urdr.Skip(connect.NewError(connect.CodeInternal, "give up"))} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			f.migrate(t)
			entered, finish := make(chan struct{}), make(chan struct{})
			var once sync.Once
			old, _ := release(t, f, publisherFunc(func(context.Context, []publish.Message) error {
				once.Do(func() { close(entered) })
				<-finish
				return result
			}), urdr.WithHandlerVersion(1))
			run(t, old)
			res := deposits(t, f, 1)
			<-entered

			var got broker
			next, mailer := release(t, f, &got, urdr.WithHandlerVersion(2))
			close(finish)
			run(t, next)
			if err := mailer.Await(awaitCtx(t), res.Token); err != nil {
				t.Fatal(err)
			}
			if keys := ids(got.messages()); !slices.Equal(keys, []string{endOf(t, res.Token)}) {
				t.Errorf("the new release published %v, want %s", keys, endOf(t, res.Token))
			}
		})
	}
}

// Events wait after a rollback until an operator returns the relay to the
// older release.
func TestARollbackNeedsTheOlderHandlerVersionSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	release(t, f, nil, urdr.WithHandlerVersion(2))

	var got broker
	old, mailer := release(t, f, &got)
	run(t, old)
	res := deposits(t, f, 1)
	admin := operatorClient(t, old)
	setVersion := func(v uint64) error {
		_, err := admin.SetReactorHandlerVersion(ctx, urdrv1.SetReactorHandlerVersionRequest_builder{Name: "mailer", HandlerVersion: v}.Build())
		return err
	}
	if p := reactor(t, old, "mailer"); p.Behind != 1 || p.HandlerVersion != 2 {
		t.Errorf("progress = %+v, want the event waiting at version 2", p)
	}
	wantCode(t, setVersion(2), connect.CodeFailedPrecondition)
	if err := setVersion(0); err != nil {
		t.Fatal(err)
	}
	if err := mailer.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	if keys := ids(got.messages()); !slices.Equal(keys, []string{endOf(t, res.Token)}) {
		t.Errorf("published %v, want %s", keys, endOf(t, res.Token))
	}
	list, err := admin.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "mailer"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := list.GetRequests(); len(rs) != 1 || rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_HANDLER_VERSION || rs[0].GetHandlerVersion() != 0 {
		t.Errorf("requests = %v, want the change of version", rs)
	}
}

func TestWithHandlerVersionPanicsBelowOne(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("WithHandlerVersion(0) did not panic")
		}
	}()
	urdr.WithHandlerVersion(0)
}
