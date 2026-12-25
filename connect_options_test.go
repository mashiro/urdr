package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func TestNewSharedOptions(t *testing.T) {
	opts := make([]urdr.Option, 2)
	opts[0] = urdr.WithMaxAttempts(2)
	client := urdrtest.NewCluster()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { urdr.New(client, opts[:1]...) })
	}
	wg.Wait()
	if opts[1] != nil {
		t.Fatal("New wrote beyond the caller slice")
	}
}

func TestConnectConfiguration(t *testing.T) {
	c := urdrtest.NewCluster()
	srv := httptest.NewServer(cluster.Handler(c))
	defer srv.Close()
	ctx := t.Context()
	remote, err := urdr.Connect(ctx, srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	srv.Close()
	if _, err := urdr.Connect(ctx, srv.URL, srv.Client()); err == nil {
		t.Fatal("connected to stopped server")
	}
	if err := remote.Migrate(ctx); err == nil {
		t.Fatal("validated stopped server")
	}
	if remote.Shards() != c.Shards() {
		t.Fatal("wrong configuration")
	}
	at := func(shard int, key string) string {
		return store.Position{Source: c.PositionInfo().GetSource(), Epoch: c.Epoch(), Shard: shard, Key: key}.String()
	}
	p, q := at(1, "9"), at(1, "90")
	if j, err := remote.ShardOf(p); err != nil || j != 1 {
		t.Fatal(j, err)
	}
	if cmp, ok := remote.ComparePositions(p, q); !ok || cmp != -1 {
		t.Fatal(cmp, ok)
	}
	if _, ok := remote.ComparePositions(p, at(2, "90")); ok {
		t.Fatal("compared different shards")
	}
}

type remoteSetupProbe struct {
	urdr.Cell
	migrations atomic.Int32
	changed    atomic.Bool
	down       atomic.Bool
}

func (c *remoteSetupProbe) Migrate(context.Context) error {
	c.migrations.Add(1)
	return nil
}

func (c *remoteSetupProbe) Check(context.Context) error {
	if c.down.Load() {
		return connect.NewError(connect.CodeUnavailable, "offline")
	}
	return nil
}

func (c *remoteSetupProbe) PositionInfo() *v.PositionInfo {
	p := c.Cell.PositionInfo()
	if c.changed.Load() {
		p.SetSource("replacement")
	}
	return p
}

func (c *remoteSetupProbe) SubscriberProgress(_ context.Context, names []string) ([]urdr.Progress, error) {
	return []urdr.Progress{{Source: "source", Name: names[0], TotalEvents: 5, Behind: 2, Lag: time.Second, Err: connect.NewError(connect.CodeDataLoss, "halted"), Stopped: true, Failing: "position", Since: time.Unix(8, 9).UTC(), UpdatedAt: time.Unix(10, 11).UTC(), Paused: true}}, nil
}

func TestHTTPCellSetupAndProgress(t *testing.T) {
	c := &remoteSetupProbe{Cell: urdrtest.NewCluster()}
	handler := cluster.Handler(c)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx := t.Context()
	remote, err := urdr.Connect(ctx, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	app := urdr.New(remote)
	if got := requests.Load(); got != 1 {
		t.Fatalf("expected one initial configuration request, got %d", got)
	}
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	c.down.Store(true)
	if err := app.Migrate(ctx); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	c.down.Store(false)
	c.changed.Store(true)
	if err := app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if c.migrations.Load() != 0 {
		t.Fatal("remote client migrated the database")
	}
	names := []string{"sub"}
	got, err := remote.SubscriberProgress(ctx, names)
	if err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	want, _ := c.SubscriberProgress(ctx, names)
	if connect.CodeOf(got[0].Err) != connect.CodeDataLoss || got[0].Err.Error() != want[0].Err.Error() {
		t.Fatal(got)
	}
	got[0].Err = nil
	want[0].Err = nil
	if got[0] != want[0] {
		t.Fatal(got)
	}
}

func TestAppReportsHaltedSubscriber(t *testing.T) {
	app := urdr.New(&remoteSetupProbe{Cell: urdrtest.NewCluster()})
	urdr.NewAction(app, "halted")
	got, err := ops.ReadStatus(t.Context(), app)
	if err != nil || len(got.Groups) != 1 || !got.Groups[0].Stopped || got.Groups[0].Err == nil {
		t.Fatalf("lost subscriber halt: %+v, %v", got, err)
	}
}

type wideCell struct {
	urdr.Cell
	shards uint32
}

func (c wideCell) PositionInfo() *v.PositionInfo {
	return v.PositionInfo_builder{Source: "wide", Epoch: "first", Shards: c.shards}.Build()
}

// The timers of an application have a counter for each shard, and its lists
// visit each, so a server cannot name just any number.
func TestConnectRefusesMoreShardsThanALogCanHave(t *testing.T) {
	t.Parallel()
	for shards, want := range map[uint32]connect.Code{store.MaxShards: 0, store.MaxShards + 1: connect.CodeDataLoss, 1 << 27: connect.CodeDataLoss} {
		srv := httptest.NewServer(cluster.Handler(wideCell{urdrtest.NewCluster(), shards}))
		defer srv.Close()
		remote, err := urdr.Connect(t.Context(), srv.URL, nil)
		if want == 0 {
			if err != nil || remote.Shards() != int(shards) {
				t.Errorf("a Cell with %d shards: %v", shards, err)
			}
		} else if connect.CodeOf(err) != want {
			t.Errorf("a Cell with %d shards: %v, want %v", shards, err, want)
		}
	}
}
