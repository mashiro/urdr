package postgres_test

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/pgtest"
	"github.com/mashiro/urdr/postgres"
)

type account struct{}

func (a account) Apply(*testv1.AccountEvent) account { return a }

func (account) Deposit(_ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
	return urdr.Events(testv1.AccountEvent_builder{
		Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

// A background projection must not pass an event whose transaction commits
// after a later-positioned event's.
func TestBackgroundProjectionDoesNotSkipALateCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := pgtest.DB(t)
	app := urdr.New(postgres.New(db))
	accounts := urdr.NewStream[account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, account.Deposit)
	var mu sync.Mutex
	var seen []uint64
	seenSnapshot := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
	projection := urdr.NewBackground(app, "seen")
	urdr.On(projection, accounts, func(_ context.Context, _ *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, e.Position)
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = app.Run(runCtx) }()

	// A transaction takes a position and stays open.
	late, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var latePosition uint64
	if err := late.QueryRowContext(ctx, `
		INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
		VALUES ('account', 'late', 1, 'deposited', $1) RETURNING position`, data).Scan(&latePosition); err != nil {
		t.Fatal(err)
	}

	// A later position commits first.
	res, err := deposit.Handle(ctx, connect.NewRequest(testv1.DepositRequest_builder{AccountId: "early", Amount: 1}.Build()))
	if err != nil {
		t.Fatal(err)
	}
	if res.Msg.GetPosition() <= latePosition {
		t.Fatalf("command position %d, want after %d", res.Msg.GetPosition(), latePosition)
	}
	req := connect.NewRequest(&struct{}{})
	req.Header().Set("Urdr-Position", strconv.FormatUint(res.Msg.GetPosition(), 10))

	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := projection.Await(short, req); err == nil {
		t.Fatal("the projection passed the command's event while an earlier one was uncommitted")
	}
	if got := seenSnapshot(); len(got) != 0 {
		t.Fatalf("seen = %v before the earlier event committed", got)
	}

	// Committing announces the event, as Append does.
	if _, err := late.ExecContext(ctx, `SELECT pg_notify('urdr', '')`); err != nil {
		t.Fatal(err)
	}
	if err := late.Commit(); err != nil {
		t.Fatal(err)
	}
	long, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := projection.Await(long, req); err != nil {
		t.Fatal(err)
	}
	if got, want := seenSnapshot(), []uint64{latePosition, res.Msg.GetPosition()}; !slices.Equal(got, want) {
		t.Errorf("seen = %v, want %v", got, want)
	}
}

func TestMigrateIsSafeToRunTwiceAtOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := pgtest.DB(t)
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Go(func() { errs[i] = postgres.New(db).Migrate(ctx) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.New(db).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}
