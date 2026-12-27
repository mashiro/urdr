package urdr_test

import (
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/store"
)

func TestCommandTokensAreBoundToTheirDatabase(t *testing.T) {
	a, b := newFixture(t), newFixture(t)
	reactor := reacting.NewView(b.app, "other", b.accounts)
	a.migrate(t)
	b.migrate(t)
	first, err := a.deposit.Execute(t.Context(), depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.deposit.Execute(t.Context(), depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	a1, err := store.ParsePosition(endOf(t, first.Token))
	if err != nil {
		t.Fatal(err)
	}
	b1, err := store.ParsePosition(endOf(t, second.Token))
	if err != nil {
		t.Fatal(err)
	}
	if a1.Source == b1.Source {
		t.Fatal("independent databases shared an identity")
	}
	wantCode(t, reactor.Await(t.Context(), first.Token), connect.CodeInvalidArgument)
	again := urdr.New(a.another())
	if err := again.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Source identity belongs to storage, not to the process that opened it.
	id := a.cell.PositionInfo().GetSource()
	if err != nil || id != a1.Source {
		t.Fatalf("source changed on reopen: %q %v", id, err)
	}
}

func TestSubscriptionsAndAdminRejectOtherDatabasePositions(t *testing.T) {
	a, b := newFixture(t), newFixture(t)
	a.migrate(t)
	b.migrate(t)
	ctx := awaitCtx(t)
	first, err := a.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	sub, err := eventClient(t, a).Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := sub.Receive()
	if err != nil {
		t.Fatal(err)
	}
	_ = sub.Close()
	other, err := eventClient(t, b).Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: msg.GetCursor()}.Build())
	if err == nil {
		defer func() { _ = other.Close() }()
		_, err = other.Receive()
	}
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = adminClient(t, b).GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: endOf(t, first.Token)}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)
}
