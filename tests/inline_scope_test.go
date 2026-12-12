package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// dbCalls counts round trips: a batch is one.
type dbCalls struct {
	n atomic.Int64
	// prepares counts the round trips that prepare a statement the
	// connection has not sent before, each beside the statement's own.
	prepares atomic.Int64
}

func (c *dbCalls) TracePrepareStart(ctx context.Context, _ *pgx.Conn, _ pgx.TracePrepareStartData) context.Context {
	return ctx
}
func (c *dbCalls) TracePrepareEnd(_ context.Context, _ *pgx.Conn, data pgx.TracePrepareEndData) {
	if !data.AlreadyPrepared {
		c.prepares.Add(1)
	}
}

func (c *dbCalls) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return ctx
}
func (*dbCalls) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (c *dbCalls) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.n.Add(1)
	return ctx
}
func (*dbCalls) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*dbCalls) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// An inline SQL projection runs for the commands of its own stream types
// alone, and costs them no database call: what its handlers execute travels
// with the append.
func TestAnInlineProjectionCostsItsCommandsNoDatabaseCall(t *testing.T) {
	t.Parallel()
	calls := &dbCalls{}
	_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	app := urdr.New(open())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	ledgers := urdr.NewStream[Account, *testv1.AccountEvent](app, "ledger")
	var projected atomic.Int64
	urdr.On(urdr.NewInline(app, "balances"), accounts, func(context.Context, store.Tx, urdr.Envelope[*testv1.AccountEvent]) error {
		projected.Add(1)
		return nil
	})
	onAccount := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId))
	onLedger := urdr.NewCommand(ledgers, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	deposit := func() error {
		_, err := onAccount.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: urdr.NewID(), Amount: 1, CommandId: urdr.NewID()}.Build())
		return err
	}
	open1 := func() error {
		_, err := onLedger.Execute(t.Context(), testv1.OpenRequest_builder{AccountId: urdr.NewID(), Email: "a@example.com", CommandId: urdr.NewID()}.Build())
		return err
	}
	// The first command of each prepares its statements.
	for _, run := range []func() error{deposit, open1} {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
	calls.n.Store(0)
	if err := deposit(); err != nil {
		t.Fatal(err)
	}
	withInline := calls.n.Swap(0)
	if err := open1(); err != nil {
		t.Fatal(err)
	}
	without := calls.n.Load()
	if projected.Load() != 2 {
		t.Errorf("the projection ran %d times, want 2: once for each deposit to the account", projected.Load())
	}
	if without != withInline {
		t.Errorf("a command on the stream without a projection used %d database calls and one with it %d, want as many", without, withInline)
	}
}
