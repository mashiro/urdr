package foundationdb

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

func TestNothingIsDecidedAfterItExpired(t *testing.T) {
	fdbtest.RequireClusters(t)
	celltest.RunDeadline(t, func(t *testing.T, clock func() time.Time) celltest.Deadline {
		domain := "deadline-" + t.Name()
		g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
		if err != nil {
			t.Fatal(err)
		}
		g.setClock(clock)
		return celltest.Deadline{Cell: g.client()}
	})
}

// Two processes decide and ask, each on its own connection. The attempt stops
// between its reading of the clock and its commit.
func TestAnExpiredAnswerEndsAnAttemptOfAnotherProcess(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	for _, shape := range celltest.Shapes {
		for _, sends := range []bool{false, true} {
			name := "ended-" + shape.Name + map[bool]string{false: "-lookup", true: "-commit"}[sends]
			t.Run(name, func(t *testing.T) {
				open := func() *gateway {
					g, err := openGateway("/tmp/4500.cluster", name, name, 2)
					if err != nil {
						t.Fatal(err)
					}
					return g
				}
				slow, other := open(), open()
				attempts := direct{slow.client(), slow}
				before := time.Now().Add(20 * time.Second)
				other.setClock(func() time.Time { return time.Now().Add(20*time.Second + cellatomic.ClockSkew) })
				var asked atomic.Bool
				slow.setClock(func() time.Time {
					now := time.Now()
					if asked.CompareAndSwap(false, true) {
						ask := shape.Lookup
						if sends {
							ask = shape.Commit
						}
						if found, err := ask(ctx, other.client(), "k", before); found || cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
							t.Errorf("the other process: found = %v, %v", found, err)
						}
						// The attempt starts again, after the answer.
						slow.setClock(func() time.Time { return time.Now().Add(20 * time.Second) })
					}
					return now
				})
				if _, err := shape.Commit(ctx, attempts, "k", before); cellatomic.ReasonOf(err) != cellatomic.ResendUndecidedReason {
					t.Errorf("the attempt = %v, want %s", err, cellatomic.ResendUndecidedReason)
				}
				if found, err := shape.Lookup(ctx, other.client(), "k", before); found || cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
					t.Errorf("later: found = %v, %v", found, err)
				}
			})
		}
	}
}

// direct commits without a packet, which reads the clock for more than the time
// of a request.
type direct struct {
	urdr.Cell
	g *gateway
}

func (d direct) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	return d.g.CommitDecision(ctx, r)
}

// Members of one packet share a transaction. The late one leaves it.
func TestAnExpiredRequestInAPacket(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openGateway("/tmp/4500.cluster", "expired-packet", "expired-packet", 2)
	if err != nil {
		t.Fatal(err)
	}
	late := decision("late", "k", 0, 1)
	late.SetPrepared(true)
	late.SetDecideBefore(timestamppb.New(time.Now().Add(-2 * cellatomic.ClockSkew)))
	out, errs := g.commitPacket(t.Context(), []*v.CommitDecisionRequest{decision("a", "k", 0, 1), late, decision("b", "k", 0, 1)})
	if errs[0] != nil || errs[2] != nil || cellatomic.ReasonOf(errs[1]) != cellatomic.ResendExpiredReason {
		t.Fatal(out, errs)
	}
}

// settled relies on FoundationDB to check a transaction that only declares a
// write conflict.
func TestADeclaredConflictEndsAnEarlierTransaction(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openGateway("/tmp/4500.cluster", "declared-conflict", "declared-conflict", 1)
	if err != nil {
		t.Fatal(err)
	}
	key := g.key(0, "declared")
	db, err := fdb.OpenDatabase("/tmp/4500.cluster")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.CreateTransaction()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get(key).Get(); err != nil {
		t.Fatal(err)
	}
	tx.Set(g.key(0, "other"), []byte{1})
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) { return nil, tx.AddWriteConflictKey(key) }); err != nil {
		t.Fatal(err)
	}
	const notCommitted = 1020
	if err, ok := tx.Commit().Get().(fdb.Error); !ok || err.Code != notCommitted {
		t.Fatalf("the earlier transaction = %v, want a conflict", err)
	}
}

// An old request and the next command have different outcome keys. Asking
// about the old one after the new command read its head must not restart it.
func TestAnExpiredLookupLeavesAnotherCommandAlone(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	const domain = "independent-expiry"
	g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
	if err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDatabase("/tmp/4500.cluster")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.CreateTransaction()
	if err != nil {
		t.Fatal(err)
	}
	r := decision("cart-a", "new", 0, 1)
	r.SetPrepared(true)
	r.SetDecideBefore(timestamppb.New(time.Now().Add(time.Minute)))
	ref := streamRef(r)
	j := g.shard(ref)
	head := g.streamKey("head", ref)
	raw, err := tx.Get(head).Get()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.stageStamped(tx, j, r, head, g.streamKey("outcome", ref, r.GetCommandId()), raw, 0, g.tokenExpiry()); err != nil {
		t.Fatal(err)
	}
	old := v.LookupDecisionRequest_builder{StreamType: ref.Type, StreamId: ref.ID, Command: "add", CommandId: "old",
		Prepared: true, DecideBefore: timestamppb.New(time.Now().Add(-time.Hour))}.Build()
	if _, err := g.LookupDecision(ctx, old); cellatomic.ReasonOf(err) != cellatomic.ResendExpiredReason {
		t.Fatalf("old command: %v", err)
	}
	if err := tx.Commit().Get(); err != nil {
		t.Fatalf("new command: %v", err)
	}
}

func TestErasedProof(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openGateway("/tmp/4500.cluster", t.Name(), t.Name(), 2)
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckErasedProof(t, g.client(), func(stream, id string) {
		_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Clear(g.streamKey("outcome", store.StreamRef{Type: "cart", ID: stream}, id))
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}
