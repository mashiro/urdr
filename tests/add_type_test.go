package urdr_test

import (
	"context"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestAddStreamType(t *testing.T) {
	for _, mode := range []string{"direct", "http"} {
		t.Run(mode, func(t *testing.T) {
			db := postgrestest.Pool(t)
			id := urdr.NewID()
			memory := urdrtest.NewCluster()
			open := func(t *testing.T) *fixture {
				t.Helper()
				ctx := t.Context()
				var c urdr.Cell
				var err error
				switch os.Getenv("URDR_TEST_CELL") {
				case "memory":
					c = memory
				case "foundationdb":
					c, err = foundationdb.OpenDomain(os.Getenv("URDR_TEST_FDB_CLUSTER_FILE"), id, id, 4)
				case "postgres", "":
					c, err = postgres.Driver{Options: []postgres.Option{postgres.WithShards(4)}}.Open(ctx, db.Config().ConnString())
				default:
					t.Fatal("unknown URDR_TEST_CELL")
				}
				if err != nil {
					t.Fatal(err)
				}
				local := c
				t.Cleanup(func() {
					if err := local.Close(); err != nil {
						t.Error(err)
					}
				})
				if mode == "http" {
					srv := httptest.NewServer(cluster.Handler(local))
					t.Cleanup(srv.Close)
					c, err = urdr.Connect(ctx, srv.URL, srv.Client())
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := c.Close(); err != nil {
							t.Error(err)
						}
					})
				}
				return newFixtureFor(db, func() urdr.Cell { return c })
			}
			var first string
			if !t.Run("initial", func(t *testing.T) {
				f := open(t)
				f.migrate(t)
				first = endOf(t, deposits(t, f, 10).Token)
			}) {
				return
			}
			f := open(t)
			savings := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "savings")
			save := urdr.NewCommand(savings, (*testv1.LimitedDepositRequest).GetAccountId, func(a Account, ctx context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
				return oneDeposit(a, ctx, cmd.GetAmount())
			})
			f.migrate(t)
			ctx := awaitCtx(t)
			second := deposits(t, f, 5)
			added, err := save.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: "1", Amount: 7}.Build())
			if err != nil {
				t.Fatal(err)
			}
			for stream, want := range map[*urdr.Stream[Account, *testv1.AccountEvent]]int64{f.accounts: 15, savings: 7} {
				state, _, err := stream.State(ctx, "1")
				if err != nil || state.Balance != want {
					t.Fatal(state, want, err)
				}
			}
			sub, err := eventClient(t, f, f.accounts, savings).Subscribe(ctx, &v.SubscribeRequest{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sub.Close() }()
			want := map[string]string{first: "account", endOf(t, second.Token): "account", endOf(t, added.Token): "savings"}
			for _, ev := range receive(t, sub, 3) {
				if typ, ok := want[ev.GetPosition()]; !ok || typ != ev.GetStreamType() {
					t.Fatal(ev)
				}
				delete(want, ev.GetPosition())
			}
		})
	}
}
