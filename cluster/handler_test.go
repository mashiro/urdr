package cluster_test

import (
	"context"
	"crypto/rand"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// The server cannot tell when a client that names no epoch connected. It can
// have done so before a restore.
func TestRequestsWithoutAnEpoch(t *testing.T) {
	srv := httptest.NewServer(cluster.Handler(urdrtest.NewCluster()))
	defer srv.Close()
	conn := connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))
	ctx := t.Context()
	info := urdrv1connect.NewCellInfoServiceClient(conn)
	if d, err := info.DescribeCell(ctx, &v.DescribeCellRequest{}); err != nil || d.GetPositions() == nil {
		t.Fatalf("a client cannot learn the epoch: %v, %v", d, err)
	}
	storage, state := urdrv1connect.NewClusterServiceClient(conn), urdrv1connect.NewCellStateServiceClient(conn)
	deliver := urdrv1connect.NewCellSubscribersServiceClient(conn)
	for name, call := range map[string]func() error{
		"read": func() error {
			_, err := storage.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build())
			return err
		},
		"pull": func() error {
			_, err := deliver.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "mail"}.Build())
			return err
		},
		"state": func() error { _, err := state.GetState(ctx, &v.GetStateRequest{}); return err },
		"progress": func() error {
			_, err := info.ReadSubscriberProgress(ctx, &v.ReadSubscriberProgressRequest{})
			return err
		},
	} {
		if err := call(); connect.CodeOf(err) != connect.CodeFailedPrecondition || urdr.BeforeRestore(err) {
			t.Errorf("%s without an epoch: %v", name, err)
		}
	}
	res, err := srv.Client().Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("a readiness probe got %s", res.Status)
	}
}

func TestServerCell(t *testing.T) {
	cell, err := postgres.Open(t.Context(), postgrestest.Pool(t).Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	testServerCell(t, cell)
}

func TestServerFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires URDR_TEST_FDB_CLUSTER_FILE")
	}
	id := rand.Text()
	cell, err := foundationdb.OpenDomain(file, id, id, 4)
	if err != nil {
		t.Fatal(err)
	}
	testServerCell(t, cell)
}

func testServerCell(t *testing.T, cell urdr.Cell) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	defer func() {
		if err := cell.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(cluster.Handler(cell))
	defer srv.Close()
	c, err := urdr.Connect(ctx, srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := srv.Config.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err == nil {
		t.Fatal("server still reachable after shutdown")
	}
	if err := cell.Check(ctx); err != nil {
		t.Fatalf("shutdown closed the caller's Cell: %v", err)
	}
}
