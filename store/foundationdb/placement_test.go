package foundationdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

func TestPlacementIncludesLiveLaneAndLogTip(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openGateway("/tmp/4500.cluster", "probe-lane", "probe-lane", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("cart1", "k", 0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "projection"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Ack(ctx, v.AckRequest_builder{Subscriber: "projection", GrantId: page.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	samples := []PlacementSample{{Ref: store.StreamRef{Type: "cart", ID: "cart1"}, CommandID: "k"}}
	_, owners, err := g.Placement(ctx, "projection", samples)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"head", "outcome", "log", "counter", "lane", "audit"} {
		if owners[kind]["127.0.0.1:4500"] != 1 {
			t.Fatalf("%s: %v", kind, owners)
		}
	}
}

func TestPlacementRetry(t *testing.T) {
	fdbtest.RequireClusters(t)
	const path = "/tmp/4500.cluster"
	g, err := openGateway(path, "placement", "placement", 2)
	if err != nil {
		t.Fatal(err)
	}
	layout, _, _ := binding(g.domain, g.source, g.shards)
	attempts := 0
	result, err := inspectPlacement(path, func(p probe) (any, error) {
		attempts++
		if attempts == 1 {
			// Inject not_committed and let FDB decide whether to retry.
			return nil, fmt.Errorf("read: %w", fdb.Error{Code: 1020})
		}
		return p.addresses(layout)
	})
	if err != nil || attempts != 2 {
		t.Fatal(attempts, err)
	}
	owners := result.([]string)
	if len(owners) != 1 || owners[0] != "127.0.0.1:4500" {
		t.Fatal(owners)
	}

	// No coordinator listens on this port in the isolated native fixture.
	offline := filepath.Join(t.TempDir(), "offline.cluster")
	if err := os.WriteFile(offline, []byte("offline:probe@127.0.0.1:4499\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = inspectPlacement(offline, func(p probe) (any, error) { return p.addresses(layout) })
	var cause fdb.Error
	if !errors.As(err, &cause) || cause.Code != 1031 {
		t.Fatalf("expected transaction_timed_out, got %v", err)
	}
}
