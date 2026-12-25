package urdr_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/store/foundationdb"
)

type clientProbe struct {
	urdr.Cell
	commits, lookups int
	lose             bool
}

func (c *clientProbe) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	c.lookups++
	return c.Cell.LookupDecision(ctx, r)
}

func (c *clientProbe) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	c.commits++
	out, err := c.Cell.CommitDecision(ctx, r)
	if err == nil && c.lose {
		c.lose = false
		return nil, connect.NewError(connect.CodeUnavailable, "reply lost")
	}
	return out, err
}

func TestCellClient(t *testing.T) {
	fdbtest.RequireClusters(t)
	open := func() (*clientProbe, *urdr.Command[loadcart.State, *load.AddItemRequest]) {
		g, e := foundationdb.OpenDomain("/tmp/4500.cluster", "client", "client", 2)
		if e != nil {
			t.Fatal(e)
		}
		probe := &clientProbe{Cell: g}
		stream := urdr.NewStream[loadcart.State, *load.CartEvent](urdr.New(probe), "cart")
		stream.SnapshotEvery(1, "load-cart-binary-v1")
		stream.SnapshotWith(loadcart.Encode, loadcart.Decode)
		return probe, load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	}
	a, one := open()
	b, two := open()
	add := func(cmd *urdr.Command[loadcart.State, *load.AddItemRequest], id string, want uint64) string {
		t.Helper()
		out, e := cmd.ExecuteSpeculative(t.Context(), load.AddItemRequest_builder{CartId: "cart", CommandId: id, Sku: "tea", Quantity: 2}.Build())
		if e != nil || out.Version != want || out.Token == "" || uint64(out.State.Lines["tea"]) != 2*want {
			t.Fatal(out, e)
		}
		return out.Token
	}
	token := add(one, "first", 1)
	add(one, "second", 2)
	if a.lookups != 0 || a.commits != 2 {
		t.Fatal(a)
	}
	add(two, "third", 3)
	if b.lookups != 1 || b.commits != 2 {
		t.Fatal(b)
	}
	a.lose = true
	add(one, "fourth", 4)
	if a.lose || a.commits != 4 || a.lookups != 2 {
		t.Fatal(a)
	}
	_, cold := open()
	if add(cold, "first", 1) != token {
		t.Fatal("original token changed")
	}
	add(cold, "fifth", 5)
}

func TestFoundationDBCell(t *testing.T) {
	fdbtest.RequireClusters(t)
	testCell(t, func(t *testing.T) urdr.Cell { return openFoundationDB(t, 0) })
}

func TestFoundationDBCellRetention(t *testing.T) {
	fdbtest.RequireClusters(t)
	testCellRetention(t, openFoundationDB)
}

func openFoundationDB(t *testing.T, retention time.Duration) urdr.Cell {
	t.Helper()
	name := urdr.NewID()
	c, err := foundationdb.OpenDomain("/tmp/4500.cluster", name, name, 4, foundationdb.WithOutcomeRetention(retention))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestFoundationDBAtomicAudit(t *testing.T) {
	fdbtest.RequireClusters(t)
	name := urdr.NewID()
	c, err := foundationdb.OpenDomain("/tmp/4500.cluster", name, name, 4)
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckAtomicOrder(t, c)
	if err := foundationdb.Audit(t.Context(), c); err != nil {
		t.Fatal(err)
	}
}

func TestFoundationDBCellPauseBounded(t *testing.T) {
	fdbtest.RequireClusters(t)
	name := urdr.NewID()
	c, err := foundationdb.OpenDomain("/tmp/4500.cluster", name, name, 256)
	if err != nil {
		t.Fatal(err)
	}
	testPauseGeneration(t, c, strings.Repeat("x", 48<<10))
}
