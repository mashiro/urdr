package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
)

// A wait says at once when the View never gets a command's events, and
// when there are none to wait for.
func TestAwaitAnswersWithoutTheViewsEvents(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	before := deposits(t, f, 1)
	app := urdr.New(f.another())
	tail := reacting.NewView(app, "tail", urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), urdr.WithStart(urdr.FromNow()))
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	wantCode(t, tail.Await(ctx, before.Token), connect.CodeOutOfRange)
	query := urdr.AwaitQuery(tail, (*testv1.ListLedgerRequest).GetAfter,
		func(context.Context, *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
			return testv1.ListLedgerResponse_builder{}.Build(), nil
		})
	_, err := query(ctx, listLedgerReq("1", before.Token, "", 0))
	wantCode(t, err, connect.CodeOutOfRange)

	noop := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil })
	res, err := noop.Execute(ctx, testv1.NoopRequest_builder{AccountId: "1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := tail.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	wantCode(t, tail.Await(ctx, endOf(t, before.Token)), connect.CodeInvalidArgument)
}
