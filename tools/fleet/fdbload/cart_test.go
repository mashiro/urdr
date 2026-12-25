package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/commandtoken"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	rpc "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

func TestK6UsesTheRequestedCluster(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	file := filepath.Join(t.TempDir(), "missing.cluster")
	err := run(t.Context(), []string{"k6", "-cluster", file})
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) || pathErr.Path != file || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("k6 with missing cluster file returned %v, want an open error for %s", err, file)
	}
}

func TestReceiptsByEvent(t *testing.T) {
	ctx := t.Context()
	db := postgrestest.Pool(t)
	if _, err := db.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	var batch deliveries
	for i, pos := range []string{"p1", "p2"} {
		batch = append(batch, urdr.Delivery[*load.CartEvent]{Envelope: urdr.Envelope[*load.CartEvent]{Position: pos, Version: uint64(i + 1), ID: drive.ID(1), Event: load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent()}})
	}
	if err := project(ctx, db, batch); err != nil {
		t.Fatal(err)
	}
	if err := project(ctx, db, batch[1:]); err != nil {
		t.Fatal(err)
	}
	// The first event in this conflicting batch must also roll back.
	batch[1].Version = 3
	if err := project(ctx, db, batch); err == nil {
		t.Fatal("accepted an altered event")
	}
	var n, units, version, calls int
	if err := db.QueryRow(ctx, "SELECT count(*),sum(units),max(version),sum(calls) FROM receipts").Scan(&n, &units, &version, &calls); err != nil {
		t.Fatal(err)
	}
	if n != 2 || units != 4 || version != 2 || calls != 3 {
		t.Fatal(n, units, version, calls)
	}
}

const source = "shop-1"

type cartClient struct {
	rpc.LoadServiceClient
	n   uint64
	pos string
}

func (c *cartClient) AddItem(_ context.Context, r *load.AddItemRequest) (*load.AddItemResponse, error) {
	c.n++
	c.pos = store.Position{Source: source, Epoch: "epoch", Key: string(rune('a' + c.n))}.String()
	rg := commandtoken.Appended(store.StreamRef{Type: "cart", ID: r.GetCartId()}, c.n, 1, c.pos)
	issuer := commandtoken.NewIssuer(source, "epoch", make([]byte, 16))
	return load.AddItemResponse_builder{Version: c.n, Token: issuer.Issue("epoch", time.Now().Add(time.Hour), rg)}.Build(), nil
}
func TestRepeatedCart(t *testing.T) {
	client := new(cartClient)
	d := driver{clients: []rpc.LoadServiceClient{client}, source: source, epoch: "epoch", sent: map[operation]event{}}
	d.lanes, d.carts = 1, 1
	slots, _ := d.send(t.Context(), 1<<30, 2, 0)
	if slots[0].ID != slots[1].ID || slots[0].CommandID == slots[1].CommandID || slots[1].Position != client.pos || slots[1].Version != 2 {
		t.Fatalf("events %v", slots)
	}
	if err := d.keep(t.Context(), slots); err != nil || len(d.sent) != 2 {
		t.Fatalf("answers %v: %v", d.sent, err)
	}
}

type allAcked struct{ foundationdb.Inspector }

func (allAcked) Progress(context.Context, string) ([]foundationdb.ShardProgress, error) {
	return []foundationdb.ShardProgress{{Committed: 1, Acked: 1}}, nil
}
func (allAcked) DecisionEvents(context.Context, []foundationdb.PlacementSample) ([]*v.ClusterRecord, error) {
	return []*v.ClusterRecord{nil}, nil
}

func TestUnknownIsNotDrained(t *testing.T) {
	d := driver{store: allAcked{}, open: map[operation]bool{{drive.ID(3), "op-3"}: true}}
	status, err := d.wait(t.Context())
	if err != nil || status.Complete || status.Unconfirmed != 1 {
		t.Fatal("reported complete while an unanswered operation could still commit")
	}
}

func TestAttemptLedger(t *testing.T) {
	ctx := t.Context()
	db := postgrestest.Pool(t)
	if _, err := db.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	d := driver{db: db, epoch: "trial", source: source, sent: map[operation]event{}, open: map[operation]bool{}}
	op := drive.Slot{ID: drive.ID(1), CommandID: "op-1", Err: "lost reply", Response: "unanswered"}
	if err := d.keep(ctx, []drive.Slot{op}); err == nil {
		t.Fatal("lost reply was successful")
	}
	op.Response = "accepted"
	op.Err, op.Position, op.Version = "", "p1", 1
	if err := d.keep(ctx, []drive.Slot{op}); err != nil {
		t.Fatal(err)
	}
	if len(d.open) != 0 || len(d.sent) != 1 {
		t.Fatal(d.open, d.sent)
	}
	var attempts int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM attempts").Scan(&attempts); err != nil || attempts != 2 {
		t.Fatal(attempts, err)
	}
	next := driver{base: 1, epoch: d.epoch, source: d.source, sent: map[operation]event{}, open: map[operation]bool{}}
	if err := next.known(ctx, db); err != nil || len(next.open) != 0 || len(next.sent) != 1 {
		t.Fatal(err, next.open, next.sent)
	}
	next.epoch = "other"
	if err := next.known(ctx, db); err == nil {
		t.Fatal("resumed in another epoch")
	}
}

func TestClaimConflict(t *testing.T) {
	d := driver{sent: map[operation]event{}, open: map[operation]bool{}}
	slots := []drive.Slot{
		{ID: "bid-" + drive.ID(0), CommandID: "op-0", Position: "p1", Version: 1},
		{ID: "bid-" + drive.ID(1), CommandID: "op-1", Response: "conflict", Err: "value already claimed"},
	}
	if err := d.keep(t.Context(), slots); err != nil || len(d.open) != 0 || len(d.sent) != 1 {
		t.Errorf("conflict counted as unresolved: %v %v", d.open, err)
	}
	if w := drive.Summarize(slots, 2, time.Second); w.Failed != 0 || w.OK != 1 || w.Sent != 2 {
		t.Errorf("claim window: %+v", w)
	}
}
