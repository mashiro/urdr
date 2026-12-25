package cluster_test

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/recovery"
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

// A proxy can repeat a header or join its values. No order of them may let a
// client from before a restore through.
func TestRequestsWithSeveralEpochs(t *testing.T) {
	cell := urdrtest.NewCluster()
	srv := httptest.NewServer(cluster.Handler(cell))
	defer srv.Close()
	now, old := cell.Epoch(), recovery.NewEpoch()
	const read, describe = urdrv1connect.CellStateServiceGetStateProcedure, urdrv1connect.CellInfoServiceDescribeCellProcedure
	refused := connect.CodeFailedPrecondition.String()
	for _, c := range []struct {
		values []string
		// read, describe and ready are what each request must get. A refusal
		// says whether the client is from before a restore.
		read, describe string
		ready          int
	}{
		{nil, refused, "ok", http.StatusOK},
		{[]string{""}, refused, "ok", http.StatusOK},
		{[]string{now}, "ok", "ok", http.StatusOK},
		{[]string{old}, "restored", "restored", http.StatusConflict},
		{[]string{now, old}, refused, refused, http.StatusBadRequest},
		{[]string{old, now}, refused, refused, http.StatusBadRequest},
		{[]string{now, now}, refused, refused, http.StatusBadRequest},
		{[]string{"", now}, refused, refused, http.StatusBadRequest},
		{[]string{now, ""}, refused, refused, http.StatusBadRequest},
		{[]string{"", ""}, refused, refused, http.StatusBadRequest},
		{[]string{now + ", " + old}, refused, refused, http.StatusBadRequest},
		{[]string{old + "," + now}, refused, refused, http.StatusBadRequest},
		{[]string{now + "," + now}, refused, refused, http.StatusBadRequest},
		{[]string{","}, refused, refused, http.StatusBadRequest},
	} {
		send := func(method, path string) (int, string) {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header["Urdr-Cell-Epoch"] = c.values
			res, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = res.Body.Close() }()
			body, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			return res.StatusCode, string(body)
		}
		for procedure, want := range map[string]string{read: c.read, describe: c.describe} {
			status, body := send(http.MethodPost, procedure)
			got := "ok"
			if status != http.StatusOK {
				if got = body; strings.Contains(body, "the database was restored") {
					got = "restored"
				} else if strings.Contains(body, refused) {
					got = refused
				}
			}
			if got != want {
				t.Errorf("%s with the epochs %q: %d %s, want %s", procedure, c.values, status, body, want)
			}
		}
		if status, _ := send(http.MethodGet, "/readyz"); status != c.ready {
			t.Errorf("/readyz with the epochs %q: %d, want %d", c.values, status, c.ready)
		}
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
